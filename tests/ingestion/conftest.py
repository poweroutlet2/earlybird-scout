import dataclasses
import json
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import pytest

from earlybird_scout.ingestion import ats_boards


class FakeBoardServer:
    """Scripted local HTTP server: each path replays its queued responses, repeating the last."""

    def __init__(self):
        self.scripts = {}
        self.requests = []
        outer = self

        class Handler(BaseHTTPRequestHandler):
            def do_GET(self):
                outer.requests.append((self.path, dict(self.headers)))
                script = outer.scripts.get(self.path.split("?")[0], [(404, None, {})])
                status, body, headers = script.pop(0) if len(script) > 1 else script[0]
                data = b"" if body is None else json.dumps(body).encode()
                self.send_response(status)
                for key, value in headers.items():
                    self.send_header(key, value)
                self.send_header("Content-Length", str(len(data)))
                self.end_headers()
                self.wfile.write(data)

            def log_message(self, *args):
                pass

        self.httpd = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.base = f"http://127.0.0.1:{self.httpd.server_port}"
        threading.Thread(target=self.httpd.serve_forever, daemon=True).start()

    def script(self, path, *responses):
        self.scripts[path] = list(responses)

    def paths(self):
        return [path for path, _ in self.requests]

    def close(self):
        self.httpd.shutdown()
        self.httpd.server_close()


@pytest.fixture
def board_server(monkeypatch):
    server = FakeBoardServer()
    sleeps = []
    monkeypatch.setattr("urllib3.util.retry.time.sleep", sleeps.append)
    server.sleeps = sleeps
    server.point = lambda provider, **urls: monkeypatch.setitem(
        ats_boards.PROVIDERS,
        provider,
        dataclasses.replace(
            ats_boards.PROVIDERS[provider],
            **{key: server.base + value for key, value in urls.items()},
        ),
    )
    yield server
    server.close()

