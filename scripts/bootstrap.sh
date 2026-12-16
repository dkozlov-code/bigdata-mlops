#!/usr/bin/env bash
set -euo pipefail

cluster=taxi-mlops
source_dir=${LAB_SOURCE:-$PWD}
results=${RESULTS:-/results}
mkdir -p "$results"
cd "$(dirname "$0")/.."

if [[ ${BUILD_IMAGES:-1} == 1 ]]; then
  for target in model spark flink; do
    docker build --target "$target" -t "taxi-$target:lab" "$source_dir" &
    pids+=("$!")
  done
  docker build -f "$source_dir/load_generator/Dockerfile" -t taxi-generator:lab "$source_dir" &
  pids+=("$!")
  for pid in "${pids[@]}"; do wait "$pid"; done
  for image in model spark flink generator; do docker image inspect "taxi-$image:lab" >/dev/null; done
fi

docker volume create taxi-mlops-storage >/dev/null
storage=$(docker volume inspect --format '{{.Mountpoint}}' taxi-mlops-storage)
docker run --rm -v taxi-mlops-storage:/state alpine:3.21 sh -c \
  'mkdir -p /state/delta/events /state/flink /state/kafka /state/redis; chmod -R a+rwX /state'
sed "s|STORAGE_PATH|$storage|g" kubernetes/kind.yaml > "$results/kind.yaml"
if ! kind get clusters | grep -qx "$cluster"; then
  kind create cluster --name "$cluster" --image kindest/node:v1.32.2 --config "$results/kind.yaml"
fi
kind export kubeconfig --name "$cluster"
kubectl taint node "$cluster-worker2" spot=true:NoSchedule --overwrite
kubectl label nodes "$cluster-worker" "$cluster-worker2" topology.kubernetes.io/zone=local --overwrite
# The control plane is the second on-demand placement option in the lab.
kubectl taint node "$cluster-control-plane" node-role.kubernetes.io/control-plane- || true
kind load docker-image --name "$cluster" taxi-model:lab taxi-spark:lab taxi-flink:lab taxi-generator:lab
kubectl create namespace taxi --dry-run=client -o yaml | kubectl apply -f -

helm repo add flink-operator https://archive.apache.org/dist/flink/flink-kubernetes-operator-1.12.1/ --force-update
helm repo add kedacore https://kedacore.github.io/charts --force-update
helm repo update
helm upgrade --install spark-operator \
  https://github.com/kubeflow/spark-operator/releases/download/v2.1.1/spark-operator-2.1.1.tgz \
  -n operators --create-namespace -f kubernetes/spark-operator/values.yaml --wait
helm upgrade --install flink-operator flink-operator/flink-kubernetes-operator --version 1.12.1 \
  -n operators -f kubernetes/flink-operator/values.yaml --wait
helm upgrade --install keda kedacore/keda --version 2.17.2 -n keda --create-namespace --wait

k() { kubectl -n taxi "$@"; }
k apply -f kubernetes/manifests/access.yaml -f kubernetes/manifests/stateful.yaml
k rollout status sts/kafka --timeout=240s
k rollout status sts/redis --timeout=240s
for topic in taxi-hours taxi-validated; do
  k exec kafka-0 -- /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 \
    --create --if-not-exists --partitions 3 --replication-factor 1 --topic "$topic"
done
k apply -f kubernetes/manifests/flink-app.yaml -f kubernetes/manifests/model.yaml \
  -f kubernetes/manifests/history.yaml -f kubernetes/manifests/keda.yaml
k wait scaledobject/audit-consumer --for=condition=Ready --timeout=180s
bash scripts/monitoring.sh

if [[ ${RUN_DEMO:-1} == 1 ]]; then
  bash scripts/run-batch.sh "$results"
  k rollout status deployment/model --timeout=180s
fi

if [[ ${SERVE_UI:-1} == 1 ]]; then
  trap 'kill $(jobs -p) 2>/dev/null || true' EXIT
  bash scripts/serve.sh &
  if [[ ${RUN_DEMO:-1} == 1 ]]; then
    python3 scripts/load_test.py --output "$results/load.json" \
      && python3 tests/check_requirements.py "$results" || echo "Automatic acceptance checks failed"
  fi
  wait
fi
