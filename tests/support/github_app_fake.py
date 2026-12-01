"""A throwaway RSA key and a local GitHub API that issues installation tokens only for JWTs that key signed."""
from __future__ import annotations

import base64
import hashlib
import json
import os
import secrets
import shutil
import tempfile
import threading
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass, field
from functools import partial
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any

from tests.support.http_listener import serve_with_short_poll

_E = 65537


def _probable_prime(bits: int) -> int:
    while True:
        n = secrets.randbits(bits) | (1 << (bits - 1)) | 1
        if all(n % p for p in (3, 5, 7, 11, 13, 17, 19, 23, 29, 31, 37)) and _miller_rabin(n):
            return n


def _miller_rabin(n: int, rounds: int = 24) -> bool:
    d, r = n - 1, 0
    while d % 2 == 0:
        d, r = d // 2, r + 1
    for _ in range(rounds):
        x = pow(secrets.randbelow(n - 3) + 2, d, n)
        if x in (1, n - 1):
            continue
        for _ in range(r - 1):
            x = pow(x, 2, n)
            if x == n - 1:
                break
        else:
            return False
    return True


def _der_int(value: int) -> bytes:
    raw = value.to_bytes((value.bit_length() + 8) // 8, "big")
    return b"\x02" + _der_len(len(raw)) + raw


def _der_len(n: int) -> bytes:
    if n < 0x80:
        return bytes([n])
    raw = n.to_bytes((n.bit_length() + 7) // 8, "big")
    return bytes([0x80 | len(raw)]) + raw


@dataclass(frozen=True)
class TestKey:
    n: int
    e: int
    pem: str

    def verifies(self, jwt: str) -> bool:
        head, payload, sig = jwt.split(".")
        signature = int.from_bytes(base64.urlsafe_b64decode(sig + "=" * (-len(sig) % 4)), "big")
        k = (self.n.bit_length() + 7) // 8
        em = pow(signature, self.e, self.n).to_bytes(k, "big")
        digest = hashlib.sha256(f"{head}.{payload}".encode()).digest()
        return em.endswith(bytes.fromhex("3031300d060960864801650304020105000420") + digest)

    @staticmethod
    def claims(jwt: str) -> dict[str, Any]:
        payload = jwt.split(".")[1]
        return json.loads(base64.urlsafe_b64decode(payload + "=" * (-len(payload) % 4)))


def make_key(bits: int = 1024) -> TestKey:
    while True:
        p, q = _probable_prime(bits // 2), _probable_prime(bits // 2)
        phi = (p - 1) * (q - 1)
        if p != q and phi % _E:
            break
    n, d = p * q, pow(_E, -1, phi)
    body = b"".join(_der_int(v) for v in (0, n, _E, d, p, q, d % (p - 1), d % (q - 1), pow(q, -1, p)))
    der = b"\x30" + _der_len(len(body)) + body
    b64 = base64.b64encode(der).decode()
    lines = "\n".join(b64[i:i + 64] for i in range(0, len(b64), 64))
    return TestKey(n=n, e=_E, pem=f"-----BEGIN RSA PRIVATE KEY-----\n{lines}\n-----END RSA PRIVATE KEY-----\n")


def write_key(path: Path, key: TestKey) -> Path:
    path.write_text(key.pem)
    path.chmod(0o400)
    return path


@dataclass
class FakeGitHubAPI:
    """Serves GET /repos/{o}/{r}/installation and POST /app/installations/{id}/access_tokens."""

    key: TestKey
    app_id: str = "12345"
    installed: dict[str, int] = field(default_factory=lambda: {})
    requests: list[dict[str, Any]] = field(default_factory=lambda: [])
    issued: list[str] = field(default_factory=lambda: [])
    expires_at: str = "2099-01-01T00:00:00Z"
    # Each issued token is appended here too, for a git server in another process that must accept it.
    tokens_file: Path | None = None
    port: int = 0

    def __post_init__(self) -> None:
        api = self

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, format: str, *args: Any) -> None:
                pass

            def _reply(self, status: int, body: dict[str, Any]) -> None:
                raw = json.dumps(body).encode()
                self.send_response(status)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(raw)))
                self.end_headers()
                self.wfile.write(raw)

            def _authorized(self) -> bool:
                auth = self.headers.get("Authorization", "")
                jwt = auth.removeprefix("Bearer ")
                return (jwt != auth and api.key.verifies(jwt)
                        and str(api.key.claims(jwt).get("iss")) == api.app_id)

            def do_GET(self) -> None:
                api.requests.append({"method": "GET", "path": self.path})
                if not self._authorized():
                    return self._reply(401, {"message": "bad JWT"})
                parts = self.path.strip("/").split("/")
                if len(parts) == 4 and parts[0] == "repos" and parts[3] == "installation":
                    repo = f"{parts[1]}/{parts[2]}".lower()
                    if repo in api.installed:
                        return self._reply(200, {"id": api.installed[repo]})
                return self._reply(404, {"message": "Not Found"})

            def do_POST(self) -> None:
                length = int(self.headers.get("Content-Length", "0"))
                body = json.loads(self.rfile.read(length) or b"{}")
                api.requests.append({"method": "POST", "path": self.path, "json": body})
                if not self._authorized():
                    return self._reply(401, {"message": "bad JWT"})
                token = f"ghs_fake{len(api.issued)}{secrets.token_hex(8)}"
                api.issued.append(token)
                if api.tokens_file is not None:
                    with api.tokens_file.open("a") as f:
                        f.write(token + "\n")
                return self._reply(201, {"token": token, "expires_at": api.expires_at})

        self._server = ThreadingHTTPServer(("127.0.0.1", self.port), Handler)
        self._thread = threading.Thread(target=self._server.serve_forever, kwargs={"poll_interval": 0.001},
                                        daemon=True)

    @property
    def url(self) -> str:
        return f"http://127.0.0.1:{self._server.server_address[1]}"

    def __enter__(self) -> FakeGitHubAPI:
        self._thread.start()
        return self

    def __exit__(self, *exc: object) -> None:
        self._server.shutdown()
        self._server.server_close()


@contextmanager
def running_broker(api: FakeGitHubAPI, *, allowed_uids: tuple[int, ...] | None = None,
                   permissions: tuple[tuple[str, str], ...] = ()) -> Iterator[Path]:
    """The GitHub App broker on a Unix socket in this process, holding api's key; yields the socket path."""
    from switchboard.github_app_broker import Broker, BrokerConfig, load_key, serve

    # A short directory: macOS caps Unix socket paths at 104 bytes.
    root = Path(tempfile.mkdtemp(prefix="gab", dir="/tmp"))
    try:
        key_file = write_key(root / "app.pem", api.key)
        config = BrokerConfig(app_id=api.app_id, key_file=key_file, owners=("kun-g", "lambdatheory"),
                              allowed_uids=(os.getuid(),) if allowed_uids is None else allowed_uids,
                              socket_path=root / "broker.sock", api_url=api.url, permissions=permissions)
        started = threading.Event()
        servers: list[Any] = []

        def ready(server: Any) -> None:
            server.serve_forever = partial(serve_with_short_poll, server)
            servers.append(server)
            started.set()

        thread = threading.Thread(target=serve, args=(Broker(config, load_key(key_file)),),
                                  kwargs={"ready": ready}, daemon=True)
        thread.start()
        assert started.wait(10), "broker did not start"
        try:
            yield config.socket_path
        finally:
            servers[0].shutdown()
            thread.join(10)
    finally:
        shutil.rmtree(root, ignore_errors=True)
