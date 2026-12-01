from __future__ import annotations

import argparse
import hmac
import http.client
import json
import re
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import urlsplit

from agent_runtime.adapters.gitlab_merge_mcp import REQUEST_ID, ROUTE
from agent_runtime.adapters.permissions import read_private_token


def server(port: int, center: str, client_token: str, center_token: str) -> ThreadingHTTPServer:
    url = urlsplit(center)
    host = url.hostname
    if (not host or url.username is not None or url.password is not None or url.path not in ("", "/")
            or url.query or url.fragment or not (url.scheme == "https" or
            (url.scheme == "http" and host in ("127.0.0.1", "::1")))):
        raise ValueError("expected a grant center HTTPS origin or loopback HTTP")
    if not client_token or not center_token or client_token == center_token:
        raise ValueError("configure two distinct credentials")

    prefix = "/proxy/grant-console"
    base = prefix + ROUTE
    connection = http.client.HTTPSConnection if url.scheme == "https" else http.client.HTTPConnection
    center_host = host

    class Handler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.0"
        timeout = 15

        def log_message(self, format: str, *args: object) -> None:
            pass

        def do_POST(self) -> None:
            self.forward()

        def do_GET(self) -> None:
            self.forward()

        def reply(self, code: int, body: bytes = b"{}") -> None:
            self.send_response(code)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def forward(self) -> None:
            auth = self.headers.get_all("Authorization") or []
            if (self.headers.get("Origin") is not None or len(auth) != 1 or not hmac.compare_digest(
                    auth[0].encode(), ("Bearer " + client_token).encode())):
                self.reply(403)
                return
            submit = self.command == "POST"
            if ((submit and self.path != base) or (not submit and
                    (not self.path.startswith(base + "/") or not REQUEST_ID.fullmatch(self.path[len(base) + 1:])))):
                self.reply(404)
                return
            headers = {"Authorization": "Bearer " + center_token, "Content-Type": "application/json"}
            for name in ("X-HB-Caller", "X-HB-Session", *(["Idempotency-Key"] if submit else [])):
                values = self.headers.get_all(name) or []
                pattern = r"[a-f0-9]{64}" if name == "Idempotency-Key" else r"[A-Za-z0-9._:@/-]{1,128}"
                if len(values) != 1 or not re.fullmatch(pattern, values[0]):
                    self.reply(400)
                    return
                headers[name] = values[0]
            length = self.headers.get_all("Content-Length") or ["0"]
            if (len(length) != 1 or not re.fullmatch(r"[0-9]{1,5}", length[0]) or int(length[0]) > 32768
                    or self.headers.get("Transfer-Encoding") or (not submit and int(length[0]))):
                self.reply(400)
                return
            upstream = connection(center_host, url.port, timeout=12)
            try:
                body = self.rfile.read(int(length[0])) if submit else None
                upstream.request(self.command, self.path[len(prefix):], body=body, headers=headers)
                response = upstream.getresponse()
                if response.status not in (200, 201, 202):
                    self.reply(response.status if 400 <= response.status < 600 else 502)
                    return
                data = response.read(32769)
                if len(data) > 32768 or not isinstance(json.loads(data), dict):
                    self.reply(502)
                    return
                self.reply(response.status, data)
            except (ValueError, OSError, http.client.HTTPException):
                self.reply(502)
            finally:
                upstream.close()

    return ThreadingHTTPServer(("127.0.0.1", port), Handler)


def main() -> None:
    parser = argparse.ArgumentParser(description="Loopback credential proxy for the grant center's HB merge route")
    parser.add_argument("--port", type=int, required=True)
    parser.add_argument("--center", required=True)
    parser.add_argument("--client-token-file", type=Path, required=True)
    parser.add_argument("--center-token-file", type=Path, required=True)
    args = parser.parse_args()
    with server(args.port, args.center, read_private_token(args.client_token_file),
                read_private_token(args.center_token_file)) as proxy:
        proxy.serve_forever()


if __name__ == "__main__":
    main()
