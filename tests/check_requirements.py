import json
import sys
from pathlib import Path


def main(directory):
    cost = json.loads((directory / "cost.json").read_text())
    load = json.loads((directory / "load.json").read_text())
    optimized = cost["runs"]["taxi-demand"]
    availability = sum(row["successful"] for row in load) / sum(row["requests"] for row in load)
    print("## METRICS ##")
    print(f"REQUIRED_COST_SAVINGS={cost['required_savings']}")
    print(f"ACHIEVED_COST_SAVINGS={cost['savings']:.2f}")
    print(f"SYSTEM_AVAILABILITY={availability:.4f}")
    print(f"COST_PER_JOB={optimized['usd']:.4f}")
    print(f"DATA_DRIFT_SCORE={optimized['data_drift_score']:.4f}")
    print(f"BACKTEST_MAPE={optimized['backtest_mape']:.4f}")
    assert cost["savings"] >= cost["required_savings"], "Modeled savings below target"
    assert {row["phase"] for row in load} == {"normal", "peak", "node-failure"}, "Missing load phase"
    assert all(row["availability"] >= 0.99 for row in load), "Availability below 99% in at least one phase"
    assert optimized["backtest_mape"] < 0.15, "Historical MAPE exceeds 15%"
    assert optimized["schema_compliance"] == 1, "Invalid data"


if __name__ == "__main__":
    main(Path(sys.argv[1] if len(sys.argv) > 1 else "runtime"))
