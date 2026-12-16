import argparse
import json
import statistics
import time
from urllib.request import urlopen

parser = argparse.ArgumentParser()
parser.add_argument("--stable-only", action="store_true")
args = parser.parse_args()
base = "http://127.0.0.1:18002/api/v1/namespaces/taxi/services/http:"
latencies = {"model": [], "model-canary": []}


def probe(service):
    started = time.monotonic()
    with urlopen(f"{base}{service}:8080/proxy/forecast", timeout=2) as response:
        payload = json.load(response)
    slots = payload["hours"]
    if len(slots) not in (23, 24) or any(row["trips"] <= 0 for row in slots):
        raise ValueError(f"Invalid release from {service}")
    latencies[service].append(1000 * (time.monotonic() - started))
    return payload


for index in range(200):
    if index % 20 == 19 and not args.stable_only:
        if probe("model-canary") != expected:
            raise SystemExit("Candidate diverges from the stable release")
    else:
        expected = probe("model")

for service, observations in latencies.items():
    if observations:
        p95 = statistics.quantiles(observations, n=20, method="inclusive")[-1]
        print(f"{service}: successful={len(observations)} p95_ms={p95:.2f}")
        if p95 > 250:
            raise SystemExit(f"{service}: latency gate failed")
