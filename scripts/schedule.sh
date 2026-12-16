#!/usr/bin/env bash
set -euo pipefail
input=${1:?Specify a Spark-readable hourly CSV path}
kubectl -n taxi create --dry-run=client -o json -f kubernetes/manifests/spark-app.yaml |
  python3 -c '
import json, sys
app = json.load(sys.stdin)
template = app["spec"]
template["arguments"] = ["--input", sys.argv[1], "--release", "today", "--publish", "--delta", "/delta/daily"]
print(json.dumps({
    "apiVersion": app["apiVersion"],
    "kind": "ScheduledSparkApplication",
    "metadata": {"name": "taxi-daily"},
    "spec": {
        "schedule": "CRON_TZ=America/New_York 30 4 * * *",
        "concurrencyPolicy": "Forbid",
        "successfulRunHistoryLimit": 3,
        "failedRunHistoryLimit": 3,
        "template": template,
    },
}))
' "$input" | kubectl -n taxi apply -f -
