# NYC Yellow Taxi: эксплуатация Big Data-пайплайна

**Сценарий:** ежедневный прогноз почасового спроса на жёлтое такси по Нью-Йорку. Прогноз должен быть готов к 06:00 `America/New_York`, историческая MAPE — ниже 15%, целевая доступность API — 99%. **Цель по затратам:** снизить расчётный cost per job не менее чем на 40%, используя on-demand для Spark driver и spot для executors.

## Архитектура

```mermaid
flowchart LR
    TLC["NYC TLC · почасовой ряд"] --> Spark["Spark Operator · batch"]
    Spark --> Delta[("Delta Lake")]
    Spark --> Redis[("Redis · прогноз и метрики")]
    Redis --> API["Model API · 2 реплики"]
    TLC --> Replay["Генератор нагрузки"]
    Replay --> Kafka[("Kafka · taxi-hours")]
    Kafka --> Flink["Flink Operator · валидация потока"]
    Flink --> Valid[("Kafka · taxi-validated")]
    Valid --> KEDA["KEDA · масштабирование audit-consumer"]
    API --> Prom["Prometheus · правила алертинга"]
    Flink --> Prom
    Kubelet["Kubelet / cAdvisor"] --> Prom
    Prom --> Grafana
```

[`data/hourly.csv.gz`](data/hourly.csv.gz) — 2 183 часовых наблюдения за январь–март 2016 из предыдущей работы `ml-production-lab4`, агрегированные из NYC TLC Yellow Taxi. Прогноз равен числу поездок в тот же местный час неделю назад. Мартовский backtest сравнивает каждый час с его собственным недельным лагом, без заглядывания вперёд. Spark проверяет схему, записывает историю в Delta и читает зафиксированную версию через `versionAsOf`. Redis получает прогноз и показатели одной транзакцией. Flink проверяет поток воспроизводимых часовых наблюдений отдельно от batch.

## Запуск и проверка

Понадобится Docker с Compose и поддержкой host networking (на Docker Desktop включается в настройках), доступ к реестрам образов и не менее 8 ГБ памяти для Docker. Из корня репозитория:

```bash
docker compose up --build
```

Сервис `kubernetes` создаёт трёхузловой kind, загружает образы, устанавливает Spark/Flink Operators и KEDA, разворачивает приложения и мониторинг. Затем запускает два Spark job и три фазы нагрузочного теста. `runtime/` содержит JSON с затратами и нагрузкой, логи drivers и Spark event logs.

| Интерфейс | URL |
|---|---|
| Kubernetes: состояние pods | http://localhost:18001/ui/ |
| Forecast API | http://localhost:18001/api/v1/namespaces/taxi/services/http:model:8080/proxy/forecast |
| Spark History | http://localhost:18080 |
| Flink UI | http://localhost:18081 |
| Grafana | http://localhost:13000 |
| Prometheus | http://localhost:19090/alerts |

Для повторной проверки с хоста:

```bash
mkdir -p runtime
export KUBECONFIG="$PWD/runtime/kubeconfig"
kind export kubeconfig --name taxi-mlops
python3 tests/check_requirements.py runtime
kubectl create --dry-run=client -f kubernetes/cloud/gpu-job.yaml -o yaml
python3 scripts/gpu_cost.py
```

Стенд воспроизводит релиз `2016-04-01`. Для рабочего расписания с ежедневно обновляемым CSV и историей больше недели: `bash scripts/schedule.sh file:///delta/live.csv`. Профиль создаёт `ScheduledSparkApplication` на 04:30 по Нью-Йорку, запрещает перекрывающиеся запуски и экспортирует метрику дедлайна. Исторический запуск позволяет оценить точность, но сам по себе не подтверждает ежедневный SLA по времени.

## Образы и Kubernetes

[`Dockerfile`](Dockerfile) собирает API на `python:3.12-slim-bookworm`, Spark 3.5.3 с Delta 3.2.1 и Flink 1.20.1. Финальный Flink-образ получает только JAR из Maven-стадии, API — только runtime-зависимости. Kafka и Redis используют закреплённые upstream-образы. Размер API на ARM64 по `docker images` снизился с **1,48 ГБ** (тот же код на полном `python:3.12-bookworm`) до **219 МБ** (−85%). Итоговые размеры Spark — 1,53 ГБ, Flink — 1,42 ГБ, генератора — 227 МБ.

Spark driver и executor запрашивают по одному ядру, 768 МБ JVM + 384 МБ overhead. В отдельном контейнере `docker run --rm --memory=768m --entrypoint java taxi-spark:lab -XshowSettings:system -version` JVM обнаружила `cgroupv2` и `Memory Limit: 768.00M`. Flink JobManager и TaskManager настроены на 0,5 CPU и 1024 МБ. Лимиты CPU и памяти Kafka, Redis, API и мониторинга заданы в [`kubernetes/manifests/`](kubernetes/manifests/).

Kafka и Redis работают как StatefulSet. На стенде состояние хранится в общем томе Docker. Исключение spot-узла из обычного планирования задано taint `spot=true:NoSchedule`. Базовый Spark запускает три фиксированных on-demand executor; оптимизированный — 1–3 spot executor с shuffle tracking и предпочтительной co-location в одной зоне. Operators согласуют состояние приложений, управляют повторными запусками и публикуют состояние CR.

## Ресурсы и стоимость

Стоимость каждого прогона рассчитывается из **фактических времён Spark event log** при заданных учебных ставках: `$0.096/час` за on-demand слот и `$0.030/час` за spot слот. В baseline обе роли on-demand; в оптимизированном прогоне — только driver. Расчёт не включает цену Kafka, Redis, мониторинга и простаивающих облачных узлов; он не является счётом провайдера.

`KEDA` масштабирует `audit-consumer` от 0 до 3 по lag темы `taxi-validated`. На стенде брокер был доступен из пространства имён KEDA по полному DNS-имени, и нагрузка активировала потребитель [с 0 до 1 реплики](docs/results/keda.log). Количество Spark executors изменяет Spark dynamic allocation. Профили CapacityScheduler YARN (`default/etl/ml = 10/60/30`) и AWS Cluster Autoscaler находятся в [`kubernetes/cloud/`](kubernetes/cloud/); в kind роль планировщика выполняет Kubernetes, а облачные node groups не поднимаются.

GPU Job задаёт `nvidia.com/gpu: 1`, GPU node selector, toleration, `spark.plugins=com.nvidia.spark.SQLPlugin` и `spark.task.resource.gpu.amount=0.25`. Без RAPIDS Spark SQL останется на CPU; без task resource Spark не резервирует долю GPU на задачу. На macOS профиль проверяется клиентским dry-run. Стоимостная модель с 45 с GPU + 2,5 с инициализации и 300 с CPU даёт `$0.0133` против `$0.0160`, полезная загрузка GPU — `94.7%`. Это пример порога окупаемости, не измерение GPU-прогона.

## Data CI/CD

[GitHub Actions](.github/workflows/ci.yml): Great Expectations проверяет входной ряд, DVC фиксирует идентичность среза, интеграция запускает kind и тесты, `workflow_dispatch` может публиковать immutable-образ в GHCR. Для деплоя требуется переменная `TAXI_DEPLOY_ENABLED=true`, environment `production` и секрет `TAXI_KUBE_CONFIG`. DVC-указатель в [`data/versioned/`](data/versioned/) проверяется на копии встроенного fixture; внешний DVC remote для стенда не требуется.

На macOS отдельно проверен запуск скрипта развёртывания из контейнера Compose с уже собранными образами и существующим kind-кластером: повторное применение манифестов прошло успешно, KEDA сообщила `Ready`. Замеры Spark и нагрузки ниже получены отдельным прогоном на этом стенде.

```mermaid
flowchart LR
    Validate["GX + DVC"] --> Test["Integration + SLO gates"]
    Test --> Candidate["Canary: smoke + 5% синтетических запросов"]
    Candidate -->|Порог пройден| Promote["Rolling update"]
    Candidate -->|Провал| Keep["Текущий stable остаётся"]
    Promote -->|Повторная проверка не прошла| Revert["Восстановить предыдущий образ"]
```

Canary сравнивает корректность ответа, доступность и задержку. Скрипт удаляет кандидата после проверки и восстанавливает образ stable при провале после promotion.

[`scripts/log_mlflow.py`](scripts/log_mlflow.py) сохраняет длительность, размер входных данных, MAPE, drift и оценку стоимости каждого прогона в MLflow; CI прикладывает локальное хранилище эксперимента к артефактам.

## Мониторинг и тесты

В Grafana предусмотрены панели инфраструктуры (CPU, память, сеть), приложения (p95, Spark spill, Flink checkpoints) и данных (drift, MAPE, schema compliance). Drift — относительное отклонение среднего спроса последних семи дней от всей более ранней истории. Prometheus проверяет drift > 0,2, spill > 1 ГБ, ошибку прогноза, его доступность и задержку публикации. При drift сначала проверяют полноту выгрузки и календарные эффекты; при spill — партиции и ресурсы исполнителей; при недоступности — Redis, readiness API и последний Spark job.

[`scripts/load_test.py`](scripts/load_test.py) воспроизводит 25, 50 и 25 запросов в секунду одновременно с отправкой записей в Kafka. В третьей фазе останавливается spot worker, после теста он возвращается в кластер. Доступность — доля корректных ответов на `/forecast`; p95 учитывает успешные HTTP-запросы до Kubernetes proxy. [`tests/check_requirements.py`](tests/check_requirements.py) печатает фиксированные метрики и проверяет 40% расчётной экономии, 99% доступности в каждой фазе и MAPE < 15%.

### Скриншоты стенда

**Kubernetes:** размещение подов, состояние и готовность компонентов.

![Поды Kubernetes](docs/screenshots/kubernetes.jpeg)

**Spark History Server:** завершённые прогоны с длительностью и ссылками на стадии.

![Spark History Server](docs/screenshots/spark.jpeg)

**Flink Operator:** поток `Taxi hourly feed` в состоянии `RUNNING`, один TaskManager и два занятых слота.

![Flink Web Dashboard](docs/screenshots/flink.jpeg)

**Grafana:** фактические CPU, память и входящий трафик контейнеров локального кластера.

![Grafana — инфраструктура](docs/screenshots/grafana-infrastructure.jpeg)

![Grafana — приложение](docs/screenshots/grafana-application.jpeg)

![Grafana — качество данных](docs/screenshots/grafana-data.jpeg)

**Prometheus:** `ForecastUnavailable` переходит в `Pending`, пока первый прогноз ещё не опубликован.

![Prometheus — правила оповещений](docs/screenshots/prometheus-alerts.jpeg)

### Результаты

Оба Spark-прогона дали MAPE **3,95%** на 742 мартовских часах. Drift — **0,0021**, schema compliance — **100%**. Стоимость в таблице рассчитана по измеренной длительности жизни driver и executors ([JSON прогона](docs/results/cost.json)).

| Профиль | Время обработки | Суммарное время executors | Модельная стоимость задачи |
| --- | ---: | ---: | ---: |
| Baseline: 3 on-demand executors | 34,70 с | 88,65 с | $0,003288 |
| On-demand driver, spot executors с dynamic allocation | 25,90 с | 29,63 с | $0,000937 |

```mermaid
xychart-beta
    title "Расчётная стоимость Spark-задачи, тысячные доли USD"
    x-axis ["Baseline", "Spot + dynamic allocation"]
    y-axis "Тысячные доли USD" 0 --> 4
    bar [3.288, 0.937]
```

Расчётная экономия составила **71,50%** при цели 40%.

| Нагрузка | Запросов в секунду | Корректные ответы | Доступность | p95 |
| --- | ---: | ---: | ---: | ---: |
| Нормальная | 25 | 375 / 375 | 100% | 8,84 мс |
| Пиковая | 50 | 750 / 750 | 100% | 7,79 мс |
| Остановка spot-узла | 25 | 375 / 375 | 100% | 11,42 мс |

[Нагрузочный прогон](docs/results/load.json) и [вывод автоматических проверок](docs/results/acceptance.log) подтверждают доступность API в трёх коротких фазах. В [canary-проверке](docs/results/canary.log) кандидат с некорректным ответом был отклонён, а исправный кандидат обработал 10/10 проб до продвижения и 200/200 после него.

Короткий нагрузочный тест не заменяет измерение долгосрочного SLA. Публикация до 06:00 проверяется на живом расписании, поэтому исторический прогон её не подтверждает. Перед эксплуатацией требуется распределённое хранилище, HA для Kafka/Redis, реальные тарифы и длительное измерение SLO.
