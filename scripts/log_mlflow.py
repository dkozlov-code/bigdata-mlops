"""Import measured batch runs into MLflow without putting MLflow in Spark."""

import argparse
import json
from pathlib import Path

import mlflow


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("report", type=Path)
    args = parser.parse_args()
    report = json.loads(args.report.read_text())
    mlflow.set_experiment("taxi-batch-cost")
    for name, run in report["runs"].items():
        with mlflow.start_run(run_name=name):
            mlflow.set_tag("cost_basis", report["cost_basis"])
            mlflow.log_params({
                "on_demand_usd_hour": report["on_demand_usd_hour"],
                "spot_usd_hour": report["spot_usd_hour"],
            })
            mlflow.log_metrics({
                "processing_time": run["processing_seconds"],
                "input_bytes": Path("data/hourly.csv.gz").stat().st_size,
                "cost_per_job": run["usd"],
                "executor_seconds": run["executor_seconds"],
                "backtest_mape": run["backtest_mape"],
                "data_drift_score": run["data_drift_score"],
            })


if __name__ == "__main__":
    main()
