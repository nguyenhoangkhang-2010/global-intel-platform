"""A stand-in for Slack / PagerDuty / e-mail: receives Grafana's webhook notifications.

It exists so the whole alert path can be exercised and verified locally: rule fires in Grafana ->
notification policy -> contact point -> HTTP POST here. Replace the contact point URL in
grafana/provisioning/alerting/contact-points.yml with a real receiver and nothing else changes.

  POST /alerts     a Grafana webhook payload (stored, one line logged per alert)
  GET  /received   everything received since start (JSON), newest last
  DELETE /received forget everything (used by tests)
  GET  /health     liveness
"""
from __future__ import annotations

import json
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

LOCK = threading.Lock()
RECEIVED: list[dict] = []


def summarize(payload: dict) -> list[str]:
    lines = []
    for alert in payload.get("alerts", []):
        labels = alert.get("labels", {})
        lines.append(f"{alert.get('status', '?'):9} {labels.get('alertname', '?')} severity={labels.get('severity', '?')}")
    return lines or [f"{payload.get('status', '?')} (no alerts in payload)"]


class Handler(BaseHTTPRequestHandler):
    def _send(self, code: int, body: object) -> None:
        data = json.dumps(body).encode()
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def do_POST(self) -> None:  # noqa: N802
        if self.path != "/alerts":
            return self._send(404, {"error": "not found"})
        length = int(self.headers.get("Content-Length", 0))
        try:
            payload = json.loads(self.rfile.read(length) or b"{}")
        except json.JSONDecodeError:
            return self._send(400, {"error": "invalid JSON"})
        with LOCK:
            RECEIVED.append({"received_at": time.time(), "payload": payload})
        for line in summarize(payload):
            print(f"[notification] {line}", flush=True)
        self._send(200, {"ok": True})

    def do_GET(self) -> None:  # noqa: N802
        if self.path == "/health":
            return self._send(200, {"ok": True})
        if self.path == "/received":
            with LOCK:
                return self._send(200, {"count": len(RECEIVED), "items": RECEIVED})
        self._send(404, {"error": "not found"})

    def do_DELETE(self) -> None:  # noqa: N802
        if self.path == "/received":
            with LOCK:
                RECEIVED.clear()
            return self._send(200, {"ok": True})
        self._send(404, {"error": "not found"})

    def log_message(self, fmt: str, *args: object) -> None:  # silence the default access log
        pass


if __name__ == "__main__":
    print("alert sink listening on :8088", flush=True)
    ThreadingHTTPServer(("0.0.0.0", 8088), Handler).serve_forever()
