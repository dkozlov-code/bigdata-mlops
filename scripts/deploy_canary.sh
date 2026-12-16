#!/usr/bin/env bash
set -euo pipefail
image=${1:?Specify candidate image}
k() { kubectl -n taxi "$@"; }
cleanup() {
  [[ -z ${proxy_pid:-} ]] || kill "$proxy_pid" 2>/dev/null || true
  k delete deployment,service model-canary --ignore-not-found >/dev/null
}
trap cleanup EXIT
k rollout status deployment/model --timeout=120s
prior=$(k get deployment model -o jsonpath='{.spec.template.spec.containers[0].image}')
[[ "$prior" != "$image" ]] || { echo "Already deployed"; exit 0; }
k get deploy,svc model -o json | python3 -c '
import json, sys
obj = json.load(sys.stdin)
for item in obj["items"]:
    item.pop("status", None)
    item["metadata"] = {"name": "model-canary", "namespace": "taxi"}
    spec = item["spec"]
    if item["kind"] == "Deployment":
        spec["replicas"] = 1
        spec["selector"]["matchLabels"]["track"] = "canary"
        spec["template"]["metadata"]["labels"]["track"] = "canary"
        spec["template"]["spec"]["containers"][0]["image"] = sys.argv[1]
    else:
        spec["selector"]["track"] = "canary"
        for key in ("clusterIP", "clusterIPs", "ipFamilies", "ipFamilyPolicy"):
            spec.pop(key, None)
print(json.dumps(obj))
' "$image" | k apply -f -
k rollout status deployment/model-canary --timeout=120s
kubectl proxy --port=18002 &
proxy_pid=$!
for attempt in $(seq 1 20); do
  if curl -fsS http://127.0.0.1:18002/version >/dev/null; then break; fi
  sleep 1
done
python3 scripts/canary.py
k set image deployment/model "model=$image"
if ! k rollout status deployment/model --timeout=180s || ! python3 scripts/canary.py --stable-only; then
  k set image deployment/model "model=$prior"
  k rollout status deployment/model --timeout=180s
  echo "Post-promotion gate failed; restored $prior" >&2
  exit 1
fi
echo "Promoted $image"
