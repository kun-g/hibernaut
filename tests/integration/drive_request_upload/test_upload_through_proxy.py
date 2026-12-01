import json
import os
import shutil
import socket
import threading
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path

import pytest

from agent_runtime.adapters.credential_proxy.gdrive_queue import (
    AuthorizedUserTokenProvider,
    REQUESTS_NOT_CONFIGURED,
    DriveQueueGuard,
    GoogleDriveHTTPClient,
    ServiceAccountTokenProvider,
    build_proxy_server,
)
from tests.support.fake_google_drive import USER_REFRESH_TOKEN, FakeGoogleDrive, make_test_service_account
from tests.support.gdrive_credential_proxy import CLIENT_TOKEN

pytestmark = pytest.mark.skipif(not shutil.which("openssl"), reason="openssl makes the test service account key")


@pytest.fixture
def setup(tmp_path: Path):
    google = FakeGoogleDrive(public_key_pem=tmp_path / "unused")
    google_server = google.serve()
    base = f"http://127.0.0.1:{google_server.server_address[1]}"
    key_path, google.public_key_pem = make_test_service_account(tmp_path, f"{base}/token")
    google.add_folder("root-q", "任务队列", "my-drive")
    google.add_folder("requests", "requests", "dev")
    google.add_file("req-readme", "README.md", "约定", "requests")
    cred = tmp_path / "requests-oauth.json"
    cred.write_text(json.dumps({"client_id": "cid", "client_secret": "sec", "refresh_token": USER_REFRESH_TOKEN,
                                "token_uri": f"{base}/token"}))
    os.chmod(cred, 0o600)
    sa_drive = GoogleDriveHTTPClient(token_provider=ServiceAccountTokenProvider(key_path=key_path), api_base=base)
    user_drive = GoogleDriveHTTPClient(token_provider=AuthorizedUserTokenProvider(credential_path=cred), api_base=base)
    servers = []

    def start(requests_drive: GoogleDriveHTTPClient | None) -> str:
        guard = DriveQueueGuard(sa_drive, root_folder_id="root-q", requests_folder_id="requests",
                                requests_drive=requests_drive)
        server = build_proxy_server(guard, host="127.0.0.1", port=0, service_name="gdrive-queue",
                                    client_token=CLIENT_TOKEN)
        threading.Thread(target=server.serve_forever, kwargs={"poll_interval": 0.01}, daemon=True).start()
        servers.append(server)
        return f"http://127.0.0.1:{server.server_address[1]}/proxy/gdrive-queue/request_create"

    yield google, start, sa_drive, user_drive
    for server in (*servers, google_server):
        server.shutdown()
        server.server_close()


def _post(url: str, body: dict[str, object]) -> tuple[int, dict[str, object]]:
    req = urllib.request.Request(url, data=json.dumps(body).encode(), method="POST",
                                 headers={"Authorization": f"Bearer {CLIENT_TOKEN}", "Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=10) as resp:
            return resp.status, json.loads(resp.read())
    except urllib.error.HTTPError as exc:
        with exc:
            return exc.code, json.loads(exc.read())


REQUEST = {
    "name": "2026-12-01-admin-users-cross-tenant",
    "files": [
        {"name": "README.md", "text": "# 跨租户改密\n\n基于 v0.9.44。\n"},
        {"name": "0005-admin-users-cross-tenant.patch", "text": "diff --git a/x b/x\n+test\n"},
    ],
}


def test_the_account_credential_writes_a_request_folder_into_requests(setup):
    google, start, _, user_drive = setup

    status, got = _post(start(user_drive), REQUEST)

    assert status == 200, got
    folder = [it for it in google.children("requests") if it.name == REQUEST["name"]]
    assert len(folder) == 1 and folder[0].mime_type == "application/vnd.google-apps.folder"
    files = {it.name: it for it in google.children(folder[0].file_id)}
    assert files["README.md"].content == "# 跨租户改密\n\n基于 v0.9.44。\n"
    assert files["README.md"].mime_type == "text/markdown"
    assert files["0005-admin-users-cross-tenant.patch"].content == "diff --git a/x b/x\n+test\n"
    assert got["folder"] == {"id": folder[0].file_id, "name": REQUEST["name"]}

    # A client retrying after a timeout: the second proxy finds the finished folder and writes nothing.
    status, again = _post(start(user_drive), REQUEST)
    assert status == 200, again
    assert again["existing"] is True and again["folder"] == got["folder"]
    assert len([it for it in google.children("requests") if it.name == REQUEST["name"]]) == 1

    other = {"name": REQUEST["name"], "files": [{"name": "README.md", "text": "另一件事\n"}]}
    status, refused = _post(start(user_drive), other)
    assert status == 409, refused


def test_the_service_account_alone_is_refused_for_lack_of_storage(setup):
    google, start, sa_drive, _ = setup

    status, got = _post(start(sa_drive), REQUEST)

    assert status == 502
    assert got == {"error": "Drive returned HTTP 403"}
    assert [it.name for it in google.children("requests")] == ["README.md"]


def test_a_failed_upload_leaves_no_request_folder_behind(setup):
    google, start, _, user_drive = setup
    google.fail_upload_named = "0005-admin-users-cross-tenant.patch"

    status, _ = _post(start(user_drive), REQUEST)

    assert status == 502
    left = [it for it in google.children("requests") if not it.trashed]
    assert [it.name for it in left] == ["README.md"]



@pytest.mark.parametrize("size", [100, 2 * 1024 * 1024])
def test_a_proxy_without_requests_answers_not_configured_whatever_the_body(setup, size):
    google, start, _, _ = setup
    url = start(None)
    body = {"name": "2026-12-01-big", "files": [{"name": "README.md", "text": "x" * size}]}

    status, got = _post(url, body)

    assert (status, got) == (403, {"error": REQUESTS_NOT_CONFIGURED})
    assert [it.name for it in google.children("requests")] == ["README.md"]


def test_a_proxy_without_requests_answers_before_reading_the_body(setup):
    _, start, _, _ = setup
    url = urllib.parse.urlsplit(start(None))
    # Headers promise 2 MiB; only a few bytes follow. Waiting for the body would never answer.
    head = (f"POST {url.path} HTTP/1.1\r\nHost: {url.netloc}\r\nAuthorization: Bearer {CLIENT_TOKEN}\r\n"
            f"Content-Type: application/json\r\nContent-Length: {2 * 1024 * 1024}\r\n\r\n").encode()
    with socket.create_connection((url.hostname, url.port), timeout=3) as sock:
        sock.sendall(head + b'{"name": "2026-12-01-x", "files": [')
        reply = b""
        while b"\r\n\r\n" not in reply or not reply.rstrip().endswith(b"}"):
            chunk = sock.recv(65536)
            if not chunk:
                break
            reply += chunk
    status_line, _, rest = reply.partition(b"\r\n")
    assert status_line.startswith(b"HTTP/1.0 403") or status_line.startswith(b"HTTP/1.1 403"), reply
    assert json.loads(rest.split(b"\r\n\r\n", 1)[1]) == {"error": REQUESTS_NOT_CONFIGURED}
