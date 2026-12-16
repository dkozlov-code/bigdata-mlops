import json
import sys
from pathlib import Path


def event_usage(path):
    app_start = app_end = None
    active = {}
    executor_seconds = 0
    spill = 0
    for line in path.open():
        event = json.loads(line)
        kind = event["Event"]
        if kind == "SparkListenerApplicationStart":
            app_start = event["Timestamp"]
        elif kind == "SparkListenerApplicationEnd":
            app_end = event["Timestamp"]
        elif kind == "SparkListenerExecutorAdded" and event["Executor ID"] != "driver":
            active[event["Executor ID"]] = event["Timestamp"]
        elif kind == "SparkListenerExecutorRemoved" and event["Executor ID"] in active:
            executor_seconds += (event["Timestamp"] - active.pop(event["Executor ID"])) / 1000
        elif kind == "SparkListenerTaskEnd":
            spill += event.get("Task Metrics", {}).get("Memory Bytes Spilled", 0)
    if app_start is None or app_end is None:
        raise ValueError(f"Incomplete Spark event log: {path}")
    return (app_end - app_start) / 1000, executor_seconds + sum(
        (app_end - started) / 1000 for started in active.values()
    ), spill


def main(results):
    # Assumed effective allocation prices, USD per driver/executor slot-hour.
    on_demand = 0.096
    spot = 0.030
    runs = {}
    for name, rate in (("taxi-baseline", on_demand), ("taxi-demand", spot)):
        log = (results / f"{name}.log").read_text()
        metrics = json.loads(next(line.split("=", 1)[1] for line in log.splitlines() if line.startswith("BATCH_METRICS=")))
        app_id = next(line.split("=", 1)[1] for line in log.splitlines() if line.startswith("SPARK_APP_ID="))
        driver_seconds, executor_seconds, spill = event_usage(results / "events" / app_id)
        runs[name] = dict(metrics, usd=(driver_seconds * on_demand + executor_seconds * rate) / 3600,
                          driver_seconds=driver_seconds, executor_seconds=executor_seconds, spill_bytes=spill)
    baseline = runs["taxi-baseline"]["usd"]
    optimized = runs["taxi-demand"]["usd"]
    report = {"cost_basis": "modeled slot-hours", "on_demand_usd_hour": on_demand, "spot_usd_hour": spot,
              "required_savings": 40, "savings": 100 * (1 - optimized / baseline), "runs": runs}
    (results / "cost.json").write_text(json.dumps(report, indent=2) + "\n")
    print(json.dumps(report, indent=2))


if __name__ == "__main__":
    main(Path(sys.argv[1]))
