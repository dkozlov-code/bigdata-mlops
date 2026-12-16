import json
import os
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from prometheus_client import CONTENT_TYPE_LATEST, Counter, Histogram, generate_latest
from redis import Redis, RedisError

store = Redis.from_url(os.getenv("REDIS_URL", "redis://redis:6379"), socket_timeout=1)
requests = Counter("taxi_http_requests_total", "Forecast requests", ["status"])
latency = Histogram("taxi_forecast_seconds", "Forecast HTTP latency")


class Handler(BaseHTTPRequestHandler):
    def send(self, status, body, content_type="application/json"):
        self.send_response(status)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        if self.path == "/live":
            self.send(200, b'{"status":"ok"}')
        elif self.path == "/metrics":
            metrics = generate_latest()
            try:
                for key in ("taxi:batch_metrics", "taxi:cost_metrics"):
                    batch = json.loads(store.get(key) or "{}")
                    metrics += "".join(f"taxi_{name} {value}\n" for name, value in batch.items()).encode()
            except RedisError:
                pass
            self.send(200, metrics, CONTENT_TYPE_LATEST)
        elif self.path in ("/ready", "/forecast"):
            start = time.monotonic()
            try:
                body = store.get("taxi:forecast")
            except RedisError:
                body = None
            status = 200 if body else 503
            if self.path == "/forecast":
                requests.labels(str(status)).inc()
                latency.observe(time.monotonic() - start)
            self.send(status, body or b'{"error":"forecast unavailable"}')
        else:
            self.send(404, b'{"error":"not found"}')

    def log_message(self, *args):
        pass


if __name__ == "__main__":
    ThreadingHTTPServer(("", 8080), Handler).serve_forever()
