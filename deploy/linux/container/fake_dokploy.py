"""A stand-in for Dokploy in the acceptance container (deploy/linux/README.md, 第 7 步). Answers only the real API
token (read from a file only root can read) and logs, per request, the method, the path and whether that token came;
never the token itself. Started by acceptance.sh as root on 127.0.0.1."""
from __future__ import annotations

import argparse
import json
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--port", type=int, required=True)
    parser.add_argument("--token-file", type=Path, required=True)
    parser.add_argument("--log", type=Path, required=True)
    opts = parser.parse_args()
    token = opts.token_file.read_text().strip()

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, format: str, *args: Any) -> None:
            pass

        def _answer(self) -> None:
            ok = self.headers.get("x-api-key") == token
            with opts.log.open("a") as log:
                log.write(json.dumps({"method": self.command, "path": self.path, "real_token": ok}) + "\n")
            endpoint = self.path.split("?", 1)[0]
            if not ok:
                status, body = 401, {"message": "Unauthorized"}
            elif self.command == "GET" and endpoint == "/api/deployment.all":
                status, body = 200, [{"deploymentId": "dep-1", "status": "done", "title": "acceptance build",
                                      "createdAt": "2026-12-01T00:00:00.000Z"}]
            elif self.command == "GET" and endpoint == "/api/application.one":
                status, body = 200, {"applicationId": "app-1", "environment": {"name": "production"}}
            elif self.command == "POST":
                status, body = 200, {"deployed": True}
            else:
                status, body = 404, {"message": "Not found"}
            raw = json.dumps(body).encode()
            self.send_response(status)
            self.send_header("content-type", "application/json")
            self.send_header("content-length", str(len(raw)))
            self.end_headers()
            self.wfile.write(raw)

        do_GET = do_POST = _answer

    ThreadingHTTPServer(("127.0.0.1", opts.port), Handler).serve_forever()


if __name__ == "__main__":
    main()
