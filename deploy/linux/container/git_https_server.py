"""Stands in for https://github.com/<owner>/<repo>.git inside the acceptance container (never on a real host).

Started as root so it can bind :443 for the name github.com (mapped to 127.0.0.1); it then drops to the hb user, so the
repositories stay that user's. Every request must carry Basic auth whose password is an installation token the fake
GitHub API issued (--tokens file); git only sends one after a 401, as with GitHub.

    python3 git_https_server.py --root DIR --cert PEM --key PEM --tokens FILE --log FILE --user hibernaut
"""
from __future__ import annotations

import argparse
import base64
import json
import os
import pwd
import ssl
import subprocess
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path


def main() -> None:
    parser = argparse.ArgumentParser()
    for name in ("--root", "--cert", "--key", "--tokens", "--log", "--user"):
        parser.add_argument(name, required=True)
    args = parser.parse_args()
    root, tokens, log = Path(args.root), Path(args.tokens), Path(args.log)

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, format: str, *a: object) -> None:
            pass

        def _record(self, **kv: object) -> None:
            with log.open("a") as f:
                f.write(json.dumps({"t": time.time(), "method": self.command, "path": self.path, **kv}) + "\n")

        def _token(self) -> str | None:
            auth = self.headers.get("Authorization", "")
            if not auth.startswith("Basic "):
                return None
            user, _, password = base64.b64decode(auth[6:]).decode().partition(":")
            return password if user == "x-access-token" else None

        def _serve(self) -> None:
            token = self._token()
            issued = set(tokens.read_text().split()) if tokens.exists() else set()
            if token is None or token not in issued:
                self._record(status=401, had_token=token is not None)
                self.send_response(401)
                self.send_header("WWW-Authenticate", 'Basic realm="GitHub"')
                self.send_header("Content-Length", "0")
                self.end_headers()
                return
            path, _, query = self.path.partition("?")
            body = self.rfile.read(int(self.headers.get("Content-Length", "0") or 0))
            env = {"PATH": "/usr/bin:/bin", "GIT_PROJECT_ROOT": str(root), "GIT_HTTP_EXPORT_ALL": "1",
                   "PATH_INFO": path, "QUERY_STRING": query, "REQUEST_METHOD": self.command,
                   "CONTENT_TYPE": self.headers.get("Content-Type", ""), "REMOTE_USER": "x-access-token",
                   "REMOTE_ADDR": "127.0.0.1", "CONTENT_LENGTH": str(len(body)),
                   "GIT_PROTOCOL": self.headers.get("Git-Protocol", "")}
            if self.headers.get("Content-Encoding"):
                env["HTTP_CONTENT_ENCODING"] = self.headers["Content-Encoding"]
            proc = subprocess.run(["git", "http-backend"], input=body, env=env, cwd=root, capture_output=True,
                                  check=False)
            # CGI output: headers, a blank line, the body; git ends header lines with "\r\n" or "\n".
            out = proc.stdout
            ends = [(out.find(sep), len(sep)) for sep in (b"\r\n\r\n", b"\n\n") if out.find(sep) >= 0]
            cut, width = min(ends) if ends else (len(out), 0)
            head, payload = out[:cut], out[cut + width:]
            status = 200
            headers: list[tuple[str, str]] = []
            for line in head.decode("latin-1").splitlines():
                key, _, value = line.partition(":")
                if key.lower() == "status":
                    status = int(value.strip().split()[0])
                elif key:
                    headers.append((key, value.strip()))
            self._record(status=status, service=query or path.rsplit("/", 1)[-1],
                         error=proc.stderr.decode(errors="replace")[-300:] if proc.returncode else "")
            self.send_response(status)
            for key, value in headers:
                self.send_header(key, value)
            self.send_header("Content-Length", str(len(payload)))
            self.end_headers()
            self.wfile.write(payload)

        do_GET = _serve
        do_POST = _serve

    server = ThreadingHTTPServer(("127.0.0.1", 443), Handler)
    context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    context.load_cert_chain(args.cert, args.key)
    server.socket = context.wrap_socket(server.socket, server_side=True)
    user = pwd.getpwnam(args.user)
    os.setgid(user.pw_gid)
    os.setuid(user.pw_uid)
    os.chdir(root)  # the directory root started in is not the hb user's to read
    server.serve_forever()


if __name__ == "__main__":
    main()
