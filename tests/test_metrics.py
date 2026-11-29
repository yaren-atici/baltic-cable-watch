import threading
from http.server import BaseHTTPRequestHandler, HTTPServer

from cablewatch import metrics

received = []


class FakeGateway(BaseHTTPRequestHandler):
    def do_PUT(self):
        body = self.rfile.read(int(self.headers["Content-Length"])).decode()
        received.append((self.path, body))
        self.send_response(200)
        self.end_headers()

    def log_message(self, *args):
        pass


def test_push_step(monkeypatch):
    server = HTTPServer(("127.0.0.1", 0), FakeGateway)
    threading.Thread(target=server.handle_request, daemon=True).start()
    monkeypatch.setenv("CW_PUSHGATEWAY", f"127.0.0.1:{server.server_port}")

    metrics.push_step("export", ok=True, seconds=1.5, events={"high": 2})

    path, body = received[-1]
    assert path.startswith("/metrics/job/cablewatch/")
    assert "/step/export" in path and "/result/ok" in path
    assert "pipeline_step_seconds 1.5" in body
    assert 'gold_events{severity="high"} 2.0' in body


def test_no_gateway_does_nothing(monkeypatch):
    monkeypatch.delenv("CW_PUSHGATEWAY", raising=False)
    metrics.push_step("silver", ok=False, seconds=1)
