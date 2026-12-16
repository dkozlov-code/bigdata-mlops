#!/usr/bin/env bash
set -euo pipefail
results=${1:-runtime}
mkdir -p "$results"
k() { kubectl -n taxi "$@"; }

for name in taxi-baseline taxi-demand; do
  k delete sparkapplication "$name" --cascade=foreground --ignore-not-found
  k delete pod "$name-driver" --ignore-not-found
  k create --dry-run=client -o json -f kubernetes/manifests/spark-app.yaml |
    python3 -c '
import json, sys
app = json.load(sys.stdin)
name = sys.argv[1]
if name == "taxi-baseline":
    app["metadata"]["name"] = name
    spec = app["spec"]
    spec["arguments"] = ["--delta", "/delta/baseline"]
    spec["dynamicAllocation"] = {"enabled": False}
    spec["executor"]["instances"] = 3
    spec["executor"]["nodeSelector"] = {"capacity": "on-demand"}
    spec["executor"].pop("tolerations")
print(json.dumps(app))
' "$name" | k apply -f -
  deadline=$((SECONDS + 420))
  while (( SECONDS < deadline )); do
    state=$(k get sparkapplication "$name" -o jsonpath='{.status.applicationState.state}')
    case "$state" in
      COMPLETED|FAILED|FAILED_SUBMISSION) break ;;
    esac
    sleep 3
  done
  driver=$(k get sparkapplication "$name" -o jsonpath='{.status.driverInfo.podName}')
  if [[ -n $driver ]]; then k logs "$driver" > "$results/$name.log" || true; fi
  if [[ $state != COMPLETED ]]; then
    echo "$name did not complete (state: ${state:-unknown}); see $results/$name.log" >&2
    exit 1
  fi
done
docker run --rm -v taxi-mlops-storage:/state:ro alpine:3.21 tar -C /state/delta -cf - events |
  tar -xf - -C "$results"
python3 scripts/cost.py "$results"
python3 - "$results/cost.json" <<'PY' | k exec -i redis-0 -- redis-cli -x SET taxi:cost_metrics
import json, sys
run = json.load(open(sys.argv[1]))["runs"]["taxi-demand"]
print(json.dumps({"cost_per_job_usd": run["usd"], "shuffle_spill_bytes": run["spill_bytes"]}))
PY
