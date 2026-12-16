#!/usr/bin/env bash
set -euo pipefail

trap 'kill $(jobs -p) 2>/dev/null || true' EXIT
trap 'exit 0' TERM INT
forward() {
  local pid
  trap 'if [[ -n ${pid:-} ]]; then kill "$pid" 2>/dev/null || true; fi; exit 0' TERM INT
  while true; do
    kubectl -n taxi port-forward "$@" &
    pid=$!
    wait "$pid" || true
    sleep 2
  done
}

kubectl proxy --port=18001 --www=ui --www-prefix=/ui/ &
forward svc/grafana 13000:3000 &
forward svc/prometheus 19090:9090 &
forward svc/taxi-stream-rest 18081:8081 &
forward deploy/spark-history 18080:18080 &
wait
