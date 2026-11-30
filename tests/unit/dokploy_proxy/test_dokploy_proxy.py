"""The Dokploy credential proxy: the only holder of the real API token. It answers two local accounts by uid, each with
its own token: hb, which may read a fixed list of endpoints and gets only listed fields back (never a password or an
environment variable), and a separate writer account, the only one whose changes go through."""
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
    FIELDS,
    SECRET_FIELD,
    load_config,
    load_secret,
    main,
    peer_uid,
    serve,
)

REAL, CLIENT, WRITER = "real-dokploy-token-123", "local-client-token-456", "writer-token-789"
HB_UID, WRITER_UID, OTHER_UID = 1003, 1005, 1004

APPLICATION = {
    "applicationId": "app-1", "name": "web", "appName": "web-x1", "applicationStatus": "done",
    "description": "clone from https://deploy:hunter2@git.example.com/web.git; key real-dokploy-token-123",
    "env": "DATABASE_URL=postgres://u:s3cret-env@db/web", "buildArgs": "NPM_TOKEN=s3cret-build",
    "password": "s3cret-pw", "customGitUrl": "https://u:s3cret-git@git.example.com/x.git",
    "registry": {"registryName": "r", "username": "bot", "password": "s3cret-registry"},
    "environment": {"environmentId": "env-1", "name": "production", "env": "SHARED=s3cret-shared"},
    "mounts": [{"mountId": "m1", "content": "API_KEY=s3cret-mount"}],
    "databasePassword": "s3cret-db", "apiKey": "s3cret-key",
}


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
                status, kind = 200, "application/json"
                if "missing" in self.path:
                    # An error message is free text: Dokploy may echo anything into it, the token included.
                    status, raw = 404, json.dumps({"message": f"Application not found ({REAL})",
                                                   "code": "NOT_FOUND"}).encode()
                elif "broken" in self.path:
                    status, kind, raw = 500, "text/html", b"<html>stack trace with s3cret-trace</html>"
                elif self.path.startswith("/api/application.one"):
                    raw = json.dumps(APPLICATION).encode()
                else:
                    raw = json.dumps([{"deploymentId": "d1", "status": "done", "logPath": "/s3cret",
                                       "title": f"commit message with {REAL}",
                                       "errorMessage": f"build failed: {REAL}"}]).encode()
                self.send_response(status)
                self.send_header("content-type", kind)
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


class Caller:
    uid: int | None = HB_UID


def start(upstream: FakeDokploy, caller: Caller | None = None, writer: bool = False):
    caller = caller or Caller()
    config = DokployProxyConfig(base_url=upstream.url, allowed_uid=HB_UID, port=0,
                                writer_uid=WRITER_UID if writer else None)
    server = serve(config, real_token=REAL, client_token=CLIENT, writer_token=WRITER if writer else None,
                   uid_of=lambda client, server: caller.uid)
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


def test_a_read_goes_out_with_the_real_token_and_comes_back_with_listed_fields(upstream) -> None:
    server, url = start(upstream)
    status, body = call(url, "/api/deployment.all?applicationId=app-1")
    server.shutdown()
    assert status == 200 and json.loads(body) == [{"deploymentId": "d1", "status": "done"}]
    assert upstream.requests == [{"method": "GET", "path": "/api/deployment.all?applicationId=app-1", "key": REAL,
                                  "body": ""}]


def test_passwords_and_environment_variables_never_leave_the_proxy(upstream) -> None:
    server, url = start(upstream)
    status, body = call(url, "/api/application.one?applicationId=app-1")
    server.shutdown()
    assert status == 200 and "s3cret" not in body and "hunter2" not in body and REAL not in body
    assert json.loads(body) == {
        "applicationId": "app-1", "name": "web", "appName": "web-x1", "applicationStatus": "done",
        "environment": {"environmentId": "env-1", "name": "production"},
    }


def test_free_text_never_leaves_the_proxy(upstream) -> None:
    # Descriptions, deployment titles and error messages are written by people or echoed by Dokploy: a token in them
    # would go out as it is, so none of them is on the list.
    server, url = start(upstream)
    reads = [call(url, "/api/deployment.all?applicationId=app-1"),
             call(url, "/api/application.one?applicationId=app-1"),
             call(url, "/api/application.one?applicationId=missing")]
    server.shutdown()
    assert [status for status, _ in reads] == [200, 200, 404]
    assert all(REAL not in body for _, body in reads)
    for free in ("description", "title", "message", "errorMessage", "code"):
        assert free not in FIELDS


def test_no_listed_field_looks_like_a_secret() -> None:
    assert [f for f in FIELDS if SECRET_FIELD.search(f)] == []
    for name in ("password", "databasePassword", "env", "buildArgs", "buildSecrets", "apiKey", "token", "sshKey",
                 "privateKey", "customGitUrl", "registry", "mounts", "content", "command"):
        assert name not in FIELDS


@pytest.mark.parametrize("endpoint", ["/api/user.get", "/api/settings.readTraefikConfig", "/api/sshKey.all",
                                      "/api/registry.all", "/api/application.readTraefikConfig",
                                      "/api/destination.all", "/api/admin.one"])
def test_only_listed_reads_are_forwarded(upstream, endpoint) -> None:
    server, url = start(upstream)
    status, body = call(url, endpoint)
    server.shutdown()
    assert status == 403 and "not on the proxy's read list" in body
    assert upstream.requests == []


@pytest.mark.parametrize("key", [None, "", "wrong", REAL, WRITER])
def test_without_the_client_token_nothing_goes_out(upstream, key) -> None:
    server, url = start(upstream, writer=True)
    status, body = call(url, "/api/project.all", key=key)
    server.shutdown()
    assert status == 401 and REAL not in body
    assert upstream.requests == []


@pytest.mark.parametrize("uid", [OTHER_UID, None, 0])
def test_other_local_users_are_refused_even_with_a_token(upstream, uid) -> None:
    # Another local user can see a token in curl's argv (ps); the proxy also asks who is calling.
    caller = Caller()
    caller.uid = uid
    server, url = start(upstream, caller, writer=True)
    results = [call(url, "/api/project.all", key=CLIENT), call(url, "/api/project.all", key=WRITER),
               call(url, "/api/application.deploy", key=WRITER, body='{"applicationId":"app-1"}')]
    server.shutdown()
    assert [status for status, _ in results] == [403, 403, 403]
    assert upstream.requests == []


def test_hb_may_only_read_whatever_it_holds(upstream) -> None:
    # A task running as hb has hb's client token; an approval it could forge must not be enough to change anything.
    server, url = start(upstream, writer=True)
    for key in (CLIENT, WRITER):
        status, _ = call(url, "/api/application.deploy", key=key, body='{"applicationId":"app-1"}')
        assert status in (401, 403)
    server.shutdown()
    assert upstream.requests == []


def test_without_a_writer_account_nothing_changes(upstream) -> None:
    caller = Caller()
    caller.uid = WRITER_UID
    server, url = start(upstream, caller)
    status, _ = call(url, "/api/application.deploy", key=WRITER, body='{"applicationId":"app-1"}')
    server.shutdown()
    assert status == 403 and upstream.requests == []


def test_the_writer_account_changes_with_its_own_token_only(upstream) -> None:
    caller = Caller()
    caller.uid = WRITER_UID
    server, url = start(upstream, caller, writer=True)
    refused = call(url, "/api/application.deploy", key=CLIENT, body='{"applicationId":"app-1"}')
    done = call(url, "/api/application.deploy", key=WRITER, body='{"applicationId":"app-1"}')
    read = call(url, "/api/deployment.all?applicationId=app-1", key=WRITER)
    server.shutdown()
    assert refused[0] == 401 and done[0] == 200 and read[0] == 200
    assert [(r["method"], r["key"]) for r in upstream.requests] == [("POST", REAL), ("GET", REAL)]
    assert upstream.requests[0]["body"] == '{"applicationId":"app-1"}'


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


def test_upstream_errors_come_back_filtered(upstream) -> None:
    server, url = start(upstream)
    missing = call(url, "/api/application.one?applicationId=missing")
    broken = call(url, "/api/application.one?applicationId=broken")
    server.shutdown()
    # Errors come back as a fixed summary: the status and its kind, nothing Dokploy wrote.
    assert missing == (404, json.dumps({"error": "not_found", "status": 404}))
    assert broken == (500, json.dumps({"error": "upstream_error", "status": 500}))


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
    conf.write_text("# no secrets here\nBASE_URL=https://flashflock.com\nPORT=9200\nALLOWED_UID=1003\n"
                    "TOKEN_FILE=/etc/x/token\nCLIENT_TOKEN_FILE=/etc/x/client.token\n")
    config = load_config(conf)
    assert (config.base_url, config.port, config.allowed_uid, config.writer_uid) == (
        "https://flashflock.com", 9200, 1003, None)
    assert (str(config.token_file), str(config.client_token_file)) == ("/etc/x/token", "/etc/x/client.token")
    conf.write_text("BASE_URL=https://flashflock.com\nALLOWED_UID=1003\nWRITER_UID=1005\n"
                    "WRITER_TOKEN_FILE=/etc/x/writer.token\n")
    config = load_config(conf)
    assert (config.writer_uid, str(config.writer_token_file)) == (1005, "/etc/x/writer.token")


@pytest.mark.parametrize("text, message", [
    ("BASE_URL=http://dokploy.example.com\nALLOWED_UID=1003\n", "https"),
    ("BASE_URL=https://flashflock.com\n", "ALLOWED_UID"),
    ("BASE_URL=https://flashflock.com\nALLOWED_UID=\n", "ALLOWED_UID"),
    ("BASE_URL=https://flashflock.com\nALLOWED_UID=1003\nWRITER_UID=1003\n", "WRITER_UID"),
    # The same uid written another way must not become a second account with write access.
    ("BASE_URL=https://flashflock.com\nALLOWED_UID=1003\nWRITER_UID=01003\n", "WRITER_UID"),
    ("BASE_URL=https://flashflock.com\nALLOWED_UID=01003\nWRITER_UID=1003\n", "WRITER_UID"),
    ("BASE_URL=https://flashflock.com\nALLOWED_UID=1003\nWRITER_UID= 1003 \n", "WRITER_UID"),
    ("BASE_URL=https://flashflock.com\nALLOWED_UID=1003\nWRITER_UID=+1003\n", "WRITER_UID"),
    ("BASE_URL=https://flashflock.com\nALLOWED_UID=1003\nWRITER_UID=\u0661\u0660\u0660\u0663\n", "WRITER_UID"),
    ("BASE_URL=https://flashflock.com\nALLOWED_UID=1003\nWRITER_UID=1e3\n", "WRITER_UID"),
    ("BASE_URL=https://flashflock.com\nALLOWED_UID=-1\n", "ALLOWED_UID"),
    ("BASE_URL=https://flashflock.com\nALLOWED_UID=1003 1005\n", "ALLOWED_UID"),
    ("BASE_URL=https://flashflock.com\nALLOWED_UID=99999999999\n", "ALLOWED_UID"),
    ("BASE_URL=https://flashflock.com\nALLOWED_UID=1003\nALLOW_CHANGES=1\n", "ALLOW_CHANGES"),
])
def test_a_config_that_would_leave_anything_open_is_refused(tmp_path: Path, text: str, message: str) -> None:
    conf = tmp_path / "proxy.env"
    conf.write_text(text)
    with pytest.raises(DokployProxyError, match=message):
        load_config(conf)


def test_one_uid_is_never_both_reader_and_writer(upstream) -> None:
    config = DokployProxyConfig(base_url=upstream.url, allowed_uid=HB_UID, port=0, writer_uid=HB_UID)
    with pytest.raises(DokployProxyError, match="WRITER_UID"):
        serve(config, real_token=REAL, client_token=CLIENT, writer_token=WRITER)


@pytest.mark.parametrize("text", ["BASE_URL=https://flashflock.com\n",
                                  "BASE_URL=https://flashflock.com\nALLOWED_UID=1003\nWRITER_UID=01003\n"])
def test_a_bad_uid_stops_the_proxy_from_starting(tmp_path: Path, capsys: pytest.CaptureFixture[str], text: str) -> None:
    conf = tmp_path / "proxy.env"
    conf.write_text(text)
    assert main(["--config", str(conf)]) == 2
    assert "UID" in capsys.readouterr().err


def test_without_a_uid_the_proxy_does_not_start(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    conf = tmp_path / "proxy.env"
    conf.write_text("BASE_URL=https://flashflock.com\n")
    assert main(["--config", str(conf)]) == 2
    assert "ALLOWED_UID" in capsys.readouterr().err
