"""The Dokploy credential proxy: the only holder of the real API token. Callers present a local client token; the
proxy swaps it for the real one, forwards only /api/<service>.<method> calls, and refuses changes while read-only."""
import http.client
import json
import os
import threading
import urllib.error
import urllib.request
from collections.abc import Iterator
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any

import pytest

from agent_runtime.adapters.credential_proxy.dokploy import (
    DokployProxyConfig,
    DokployProxyError,
    load_config,
    load_secret,
    peer_uid,
    serve,
)

REAL, CLIENT = "real-dokploy-token-123", "local-client-token-456"


class FakeDokploy:
    def __init__(self) -> None:
        self.requests: list[dict[str, Any]] = []
        fake = self

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, format: str, *args: Any) -> None:
                pass

            def _answer(self) -> None:
                size = int(self.headers.get("content-length") or 0)
                fake.requests.append({"method": self.command, "path": self.path, "key": self.headers.get("x-api-key"),
                                      "body": self.rfile.read(size).decode() if size else ""})
                status = 404 if "missing" in self.path else 200
                raw = json.dumps([{"deploymentId": "d1", "status": "done"}]).encode()
                self.send_response(status)
                self.send_header("content-type", "application/json")
                self.send_header("content-length", str(len(raw)))
                self.end_headers()
                self.wfile.write(raw)

            do_GET = do_POST = _answer

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        threading.Thread(target=self.server.serve_forever, kwargs={"poll_interval": 0.02}, daemon=True).start()
        self.url = f"http://127.0.0.1:{self.server.server_address[1]}"


@pytest.fixture
def upstream() -> Iterator[FakeDokploy]:
    fake = FakeDokploy()
    yield fake
    fake.server.shutdown()


def start(upstream: FakeDokploy, allow_changes: bool = False, allowed_uid: int | None = None,
          uid_of: Any = lambda client, server: None):
    config = DokployProxyConfig(base_url=upstream.url, port=0, allow_changes=allow_changes, allowed_uid=allowed_uid)
    server = serve(config, real_token=REAL, client_token=CLIENT, uid_of=uid_of)
    threading.Thread(target=server.serve_forever, kwargs={"poll_interval": 0.02}, daemon=True).start()
    return server, f"http://127.0.0.1:{server.server_address[1]}"


def call(url: str, path: str, *, key: str | None = CLIENT, body: str | None = None) -> tuple[int, str]:
    headers = {"accept": "application/json"} | ({"x-api-key": key} if key is not None else {})
    request = urllib.request.Request(url + path, data=body.encode() if body is not None else None, headers=headers,
                                     method="POST" if body is not None else "GET")
    try:
        with urllib.request.urlopen(request, timeout=5) as response:
            return response.status, response.read().decode()
    except urllib.error.HTTPError as exc:
        return exc.code, exc.read().decode()


def test_a_read_goes_out_with_the_real_token_and_comes_back(upstream) -> None:
    server, url = start(upstream)
    status, body = call(url, "/api/deployment.all?applicationId=app-1")
    server.shutdown()
    assert status == 200 and json.loads(body)[0]["status"] == "done"
    assert upstream.requests == [{"method": "GET", "path": "/api/deployment.all?applicationId=app-1", "key": REAL,
                                  "body": ""}]


@pytest.mark.parametrize("key", [None, "", "wrong", REAL])
def test_without_the_client_token_nothing_goes_out(upstream, key) -> None:
    server, url = start(upstream)
    status, body = call(url, "/api/project.all", key=key)
    server.shutdown()
    assert status == 401 and REAL not in body
    assert upstream.requests == []


def test_changes_wait_for_the_cutover(upstream) -> None:
    server, url = start(upstream)
    status, body = call(url, "/api/application.deploy", body='{"applicationId":"app-1"}')
    server.shutdown()
    assert status == 403 and "read-only" in body
    assert upstream.requests == []
    server, url = start(upstream, allow_changes=True)
    status, _ = call(url, "/api/application.deploy", body='{"applicationId":"app-1"}')
    server.shutdown()
    assert status == 200
    assert upstream.requests[-1] == {"method": "POST", "path": "/api/application.deploy", "key": REAL,
                                     "body": '{"applicationId":"app-1"}'}


@pytest.mark.parametrize("path", ["/", "/api/", "/api/../etc/passwd", "/api/project.all/../x", "/settings",
                                  "//evil.example/api/project.all", "/api/a.b?x=1\r\nHost: y"])
def test_only_api_calls_are_forwarded(upstream, path) -> None:
    server, url = start(upstream)
    try:
        status, _ = call(url, path)
    except (ValueError, http.client.HTTPException, OSError):
        status = 400  # the client library refused to send it at all
    server.shutdown()
    assert status in (400, 404)
    assert upstream.requests == []


def test_upstream_errors_pass_through_without_the_token(upstream) -> None:
    server, url = start(upstream)
    status, body = call(url, "/api/application.one?applicationId=missing")
    server.shutdown()
    assert status == 404 and REAL not in body


def test_only_the_hb_user_may_call_even_with_the_client_token(upstream) -> None:
    # Another local user can see the client token in curl's argv (ps); the proxy also asks who is calling.
    seen: list[tuple[Any, Any]] = []

    def uid_of(client: Any, server: Any) -> int | None:
        seen.append((client, server))
        return {1003: 1003, 1004: 1004}.get(len(seen) + 1002)

    server, url = start(upstream, allowed_uid=1003, uid_of=uid_of)
    first = call(url, "/api/project.all")
    second = call(url, "/api/project.all")
    third = call(url, "/api/project.all")
    server.shutdown()
    assert first[0] == 200 and second[0] == 403 and third[0] == 403  # uid 1003, uid 1004, unknown
    assert len(upstream.requests) == 1
    assert seen[0][1][1] == server.server_address[1]


def test_peer_uid_reads_the_kernels_socket_table(tmp_path: Path) -> None:
    table = tmp_path / "tcp"
    table.write_text(
        "  sl  local_address rem_address   st tx_queue rx_queue tr tm->when retrnsmt   uid  timeout inode\n"
        "   0: 0100007F:23F0 00000000:0000 0A 00000000:00000000 00:00000000 00000000   995        0 1 1\n"
        "   1: 0100007F:D431 0100007F:23F0 01 00000000:00000000 00:00000000 00000000  1003        0 2 1\n"
        "   2: 0100007F:23F0 0100007F:D431 01 00000000:00000000 00:00000000 00000000   995        0 3 1\n")
    assert peer_uid(("127.0.0.1", 0xD431), ("127.0.0.1", 0x23F0), tables=(table,)) == 1003
    assert peer_uid(("127.0.0.1", 0xD432), ("127.0.0.1", 0x23F0), tables=(table,)) is None
    assert peer_uid(("127.0.0.1", 0xD431), ("127.0.0.1", 0x23F0), tables=(tmp_path / "missing",)) is None


def test_secret_files_must_be_private(tmp_path: Path) -> None:
    secret = tmp_path / "token"
    secret.write_text(REAL + "\n")
    for mode in (0o644, 0o640, 0o700, 0o500):
        secret.chmod(mode)
        with pytest.raises(DokployProxyError, match="0400 or 0600"):
            load_secret(secret, owner_uid=os.getuid())
    secret.chmod(0o400)
    assert load_secret(secret, owner_uid=os.getuid()) == REAL
    with pytest.raises(DokployProxyError, match="must belong to"):
        load_secret(secret, owner_uid=os.getuid() + 1)
    secret.chmod(0o600)
    secret.write_text("\n")
    with pytest.raises(DokployProxyError, match="empty"):
        load_secret(secret, owner_uid=os.getuid())


def test_config_file(tmp_path: Path) -> None:
    conf = tmp_path / "proxy.env"
    conf.write_text("# no secrets here\nBASE_URL=https://flashflock.com\nPORT=9200\nALLOW_CHANGES=0\n"
                    "TOKEN_FILE=/etc/x/token\nCLIENT_TOKEN_FILE=/etc/x/client.token\nALLOWED_UID=1003\n")
    config = load_config(conf)
    assert config.allowed_uid == 1003
    assert (config.base_url, config.port, config.allow_changes) == ("https://flashflock.com", 9200, False)
    assert (str(config.token_file), str(config.client_token_file)) == ("/etc/x/token", "/etc/x/client.token")
    conf.write_text("BASE_URL=http://dokploy.example.com\n")
    with pytest.raises(DokployProxyError, match="https"):
        load_config(conf)
