import argparse
import concurrent.futures
import json
import math
import subprocess
import time
from pathlib import Path
from urllib.request import urlopen

API = "http://127.0.0.1:18001/api/v1/namespaces/taxi/services/http:model:8080/proxy/forecast"
NODE = "taxi-mlops-worker2"


def kubectl(*arguments, **kwargs):
    return subprocess.run(["kubectl", "-n", "taxi", *arguments], check=True, text=True, **kwargs)


def request(url):
    started = time.monotonic()
    try:
        with urlopen(url, timeout=2) as response:
            forecast = json.load(response)
        ok = len(forecast["hours"]) in (23, 24) and all(row["trips"] > 0 for row in forecast["hours"])
    except (OSError, ValueError, KeyError):
        ok = False
    return ok, (time.monotonic() - started) * 1000


def phase(name, rate, duration, url):
    fault = name == "node-failure"
    job = f"load-{name}"
    kubectl("delete", "job", job, "--ignore-not-found")
    generator = {
        "apiVersion": "batch/v1", "kind": "Job", "metadata": {"name": job},
        "spec": {"backoffLimit": 0, "template": {"spec": {
            "restartPolicy": "Never", "nodeSelector": {"capacity": "on-demand"},
            "containers": [{"name": "source", "image": "taxi-generator:lab", "imagePullPolicy": "IfNotPresent",
                            "env": [{"name": "RATE", "value": str(rate)}, {"name": "DURATION", "value": str(duration)}],
                            "resources": {"requests": {"cpu": "50m", "memory": "32Mi"},
                                          "limits": {"cpu": "500m", "memory": "128Mi"}}}],
        }}}
    }
    kubectl("apply", "-f", "-", input=json.dumps(generator))
    kubectl("wait", "pod", "-l", f"job-name={job}", "--for=create", "--timeout=90s")
    kubectl("wait", "pod", "-l", f"job-name={job}", "--for=condition=Ready", "--timeout=90s")
    started = time.monotonic()
    stop = None
    try:
        with concurrent.futures.ThreadPoolExecutor(max_workers=32) as pool:
            pending = []
            for index in range(rate * duration):
                time.sleep(max(0, started + index / rate - time.monotonic()))
                if fault and index == rate * 3:
                    stop = subprocess.Popen(["docker", "stop", "-t", "0", NODE])
                pending.append(pool.submit(request, url))
            observed = [future.result() for future in pending]
    finally:
        if stop is not None:
            if stop.wait(timeout=45) != 0:
                raise RuntimeError("Failed to stop the spot worker")
            subprocess.run(["docker", "start", NODE], check=True)
            kubectl("wait", f"node/{NODE}", "--for=condition=Ready", "--timeout=120s")
    kubectl("wait", f"job/{job}", "--for=condition=Complete", "--timeout=120s")
    successful = sorted(latency for ok, latency in observed if ok)
    return {"phase": name, "target_rps": rate, "requests": len(observed), "successful": len(successful),
            "availability": len(successful) / len(observed),
            "p95_ms": successful[math.ceil(0.95 * len(successful)) - 1] if successful else None}


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--output", type=Path, default=Path("runtime/load.json"))
    parser.add_argument("--duration", type=int, default=15)
    parser.add_argument("--url", default=API)
    args = parser.parse_args()
    reports = [phase(name, rate, args.duration, args.url)
               for name, rate in (("normal", 25), ("peak", 50), ("node-failure", 25))]
    args.output.write_text(json.dumps(reports, indent=2) + "\n")
    print(json.dumps(reports, indent=2))
