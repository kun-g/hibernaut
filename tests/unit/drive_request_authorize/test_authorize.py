import base64
import hashlib
import json
import stat
import threading
import urllib.parse
import urllib.request
from pathlib import Path

import pytest

from agent_runtime.adapters.credential_proxy.gdrive_authorize import DRIVE_FILE_SCOPE, AuthorizeError, authorize


@pytest.fixture
def client_file(tmp_path: Path) -> Path:
    path = tmp_path / "client.json"
    path.write_text(json.dumps({"installed": {"client_id": "cid.apps", "client_secret": "csecret",
                                              "token_uri": "https://token.test/token"}}))
    path.chmod(0o600)
    return path


class FakeGoogle:
    def __init__(self, *, scope: str = DRIVE_FILE_SCOPE, refresh_token: str = "1//refresh") -> None:
        self.scope = scope
        self.refresh_token = refresh_token
        self.calls: list[tuple[str, dict[str, str], bytes | None]] = []
        self.auth_params: dict[str, str] = {}

    def http(self, method: str, url: str, headers, body: bytes | None) -> bytes:
        self.calls.append((url, dict(headers), body))
        if url == "https://token.test/token":
            form = dict(urllib.parse.parse_qsl((body or b"").decode()))
            challenge = base64.urlsafe_b64encode(hashlib.sha256(form["code_verifier"].encode()).digest()).rstrip(b"=")
            assert challenge.decode() == self.auth_params["code_challenge"]
            assert form["code"] == "the-code" and form["redirect_uri"] == self.auth_params["redirect_uri"]
            reply: dict[str, str] = {"access_token": "ya29.fresh", "scope": self.scope}
            if self.refresh_token:
                reply["refresh_token"] = self.refresh_token
            return json.dumps(reply).encode()
        if url == "https://oauth2.googleapis.com/revoke":
            return b"{}"
        if url.startswith("https://www.googleapis.com/drive/v3/files"):
            return json.dumps({"id": "new-requests-folder"}).encode()
        raise AssertionError(url)

    def browser(self, url: str, *, state: str | None = None) -> None:
        # Stands in for the person: signs in, and Google redirects to the loopback address with a code.
        self.auth_params = dict(urllib.parse.parse_qsl(urllib.parse.urlsplit(url).query))
        params = {"code": "the-code", "state": state or self.auth_params["state"]}
        target = f"{self.auth_params['redirect_uri']}?{urllib.parse.urlencode(params)}"
        threading.Thread(target=lambda: urllib.request.urlopen(target, timeout=5).read(), daemon=True).start()


def test_writes_a_private_drive_file_credential_and_creates_the_folder(client_file, tmp_path):
    google = FakeGoogle()
    out = tmp_path / "requests-oauth.json"

    folder = authorize(client_file, out, show_url=google.browser, login_hint="owner@example.com",
                       create_folder="requests", http_request=google.http)

    assert folder == "new-requests-folder"
    assert google.auth_params["scope"] == DRIVE_FILE_SCOPE
    assert google.auth_params["access_type"] == "offline"
    assert google.auth_params["login_hint"] == "owner@example.com"
    assert google.auth_params["redirect_uri"].startswith("http://127.0.0.1:")
    assert stat.S_IMODE(out.stat().st_mode) == 0o600
    assert json.loads(out.read_text()) == {"type": "authorized_user", "client_id": "cid.apps",
                                           "client_secret": "csecret", "refresh_token": "1//refresh",
                                           "token_uri": "https://token.test/token"}
    _, headers, body = google.calls[-1]
    assert headers["Authorization"] == "Bearer ya29.fresh"
    assert json.loads(body or b"{}") == {"name": "requests", "mimeType": "application/vnd.google-apps.folder"}


def test_ignores_a_callback_with_another_state(client_file, tmp_path):
    google = FakeGoogle()

    def browser(url: str) -> None:
        google.browser(url, state="forged")

    with pytest.raises(AuthorizeError, match="timed out"):
        authorize(client_file, tmp_path / "out.json", show_url=browser, http_request=google.http, timeout=0.5)
    assert google.calls == []
    assert not (tmp_path / "out.json").exists()


@pytest.mark.parametrize(("google", "reason"), [
    (FakeGoogle(refresh_token=""), "no refresh token"),
    (FakeGoogle(scope="openid"), "drive.file permission was not granted"),
    (FakeGoogle(scope=""), "drive.file permission was not granted"),
    (FakeGoogle(scope=f"{DRIVE_FILE_SCOPE} https://www.googleapis.com/auth/drive"), "more than drive.file"),
])
def test_refuses_an_unusable_grant(client_file, tmp_path, google, reason):
    with pytest.raises(AuthorizeError, match=reason):
        authorize(client_file, tmp_path / "out.json", show_url=google.browser, http_request=google.http)
    assert not (tmp_path / "out.json").exists()


def test_never_overwrites_an_existing_credential(client_file, tmp_path):
    out = tmp_path / "out.json"
    out.write_text("keep")
    with pytest.raises(AuthorizeError, match="already exists"):
        authorize(client_file, out, show_url=FakeGoogle().browser)
    assert out.read_text() == "keep"


def test_a_wider_grant_is_revoked_before_refusing(client_file, tmp_path):
    google = FakeGoogle(scope=f"https://www.googleapis.com/auth/drive.readonly {DRIVE_FILE_SCOPE}")
    with pytest.raises(AuthorizeError, match=r"more than drive.file \(https://www.googleapis.com/auth/drive.readonly\)"):
        authorize(client_file, tmp_path / "out.json", show_url=google.browser, http_request=google.http,
                  create_folder="requests")
    url, _, body = google.calls[-1]
    assert url == "https://oauth2.googleapis.com/revoke"
    assert urllib.parse.parse_qs((body or b"").decode()) == {"token": ["1//refresh"]}
    assert not (tmp_path / "out.json").exists()


@pytest.mark.parametrize("mode", [0o640, 0o604, 0o644])
def test_refuses_a_client_secret_others_can_read(client_file, tmp_path, mode):
    client_file.chmod(mode)
    google = FakeGoogle()
    shown: list[str] = []
    with pytest.raises(AuthorizeError, match="readable by group or others"):
        authorize(client_file, tmp_path / "out.json", show_url=shown.append, http_request=google.http)
    assert shown == [] and google.calls == []
