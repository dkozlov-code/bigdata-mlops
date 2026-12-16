#!/usr/bin/env bash
set -euo pipefail

good=taxi-model:canary-good
bad=taxi-model:canary-bad
before=$(kubectl -n taxi get deploy model -o jsonpath='{.spec.template.spec.containers[0].image}')

docker tag taxi-model:lab "$good"
docker build -t "$bad" -f - . <<'DOCKERFILE'
FROM taxi-model:lab
# Healthy endpoints and Redis access, but an invalid response to the forecast smoke test.
CMD ["python", "-c", "import app.server as app; send = app.Handler.send; app.Handler.send = lambda self, status, body, *args: send(self, status, b'{}' if self.path == '/forecast' else body, *args); app.ThreadingHTTPServer(('', 8080), app.Handler).serve_forever()"]
DOCKERFILE
kind load docker-image --name taxi-mlops "$good" "$bad"
if bash scripts/deploy_canary.sh "$bad"; then
  echo "Invalid candidate was promoted" >&2
  exit 1
fi
test "$(kubectl -n taxi get deploy model -o jsonpath='{.spec.template.spec.containers[0].image}')" = "$before"
echo "Invalid candidate rejected; stable image retained"
bash scripts/deploy_canary.sh "$good"
test "$(kubectl -n taxi get deploy model -o jsonpath='{.spec.template.spec.containers[0].image}')" = "$good"
