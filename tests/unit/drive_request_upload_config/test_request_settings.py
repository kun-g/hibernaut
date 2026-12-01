import json
import os
from pathlib import Path

import pytest

from agent_runtime.adapters.credential_proxy.gdrive_queue import (
    AuthorizedUserTokenProvider,
    GoogleDriveHTTPClient,
    build_guard,
    load_proxy_config,
)
from tests.support.gdrive_credential_proxy import CLIENT_TOKEN


def _private(path: Path, text: str) -> Path:
    path.write_text(text)
    os.chmod(path, 0o600)
    return path


@pytest.fixture
def write_config(tmp_path: Path):
    key = _private(tmp_path / "sa.json", json.dumps({"client_email": "sa@x", "private_key": "TEST"}))
    token = _private(tmp_path / "client.token", CLIENT_TOKEN)

    def write(**extra: str) -> Path:
        values = {"service_account_key_file": str(key), "client_token_file": str(token), "root_folder_id": "root-q",
                  **extra}
        path = tmp_path / "proxy.toml"
        path.write_text("".join(f"{k} = {json.dumps(v)}\n" for k, v in values.items()))
        return path

    return write


def test_request_uploads_are_off_unless_a_folder_is_configured(write_config):
    cfg = load_proxy_config(write_config())
    assert (cfg.requests_folder_id, cfg.requests_credential_file) == ("", None)
    guard = build_guard(cfg)
    assert guard._requests_drive is None  # pyright: ignore[reportPrivateUsage]


def test_requests_folder_alone_uses_the_service_account(write_config):
    guard = build_guard(load_proxy_config(write_config(requests_folder_id="req-folder")))
    assert guard._requests_drive is guard._drive  # pyright: ignore[reportPrivateUsage]


def test_a_requests_credential_gets_its_own_drive_client(write_config, tmp_path):
    cred = _private(tmp_path / "requests-oauth.json",
                    json.dumps({"client_id": "c", "client_secret": "s", "refresh_token": "r"}))
    cfg = load_proxy_config(write_config(requests_folder_id="req-folder", requests_credential_file=str(cred)))
    assert cfg.requests_credential_file == cred
    guard = build_guard(cfg)
    requests_drive = guard._requests_drive  # pyright: ignore[reportPrivateUsage]
    assert isinstance(requests_drive, GoogleDriveHTTPClient)
    assert requests_drive is not guard._drive  # pyright: ignore[reportPrivateUsage]
    assert isinstance(requests_drive._tokens, AuthorizedUserTokenProvider)  # pyright: ignore[reportPrivateUsage]


def test_rejects_unsafe_request_settings(write_config, tmp_path):
    cred = tmp_path / "requests-oauth.json"
    cred.write_text("{}")
    os.chmod(cred, 0o644)
    with pytest.raises(ValueError, match="readable by group or others"):
        load_proxy_config(write_config(requests_folder_id="req-folder", requests_credential_file=str(cred)))
    os.chmod(cred, 0o600)
    with pytest.raises(ValueError, match="needs requests_folder_id"):
        load_proxy_config(write_config(requests_credential_file=str(cred)))
    with pytest.raises(ValueError, match="requests_folder_id must be a Drive folder ID"):
        load_proxy_config(write_config(requests_folder_id="../x"))


def test_refresh_token_is_exchanged_once_and_cached(tmp_path):
    calls: list[tuple[str, bytes | None]] = []

    def http(method: str, url: str, headers, body: bytes | None) -> bytes:
        calls.append((url, body))
        return json.dumps({"access_token": "ya29.user", "expires_in": 3600}).encode()

    path = _private(tmp_path / "cred.json", json.dumps({"client_id": "cid", "client_secret": "sec", "refresh_token": "ref"}))
    now = [1000.0]
    provider = AuthorizedUserTokenProvider(credential_path=path, http_request=http, clock=lambda: now[0])
    assert provider.get_token() == "ya29.user"
    assert provider.get_token() == "ya29.user"
    now[0] += 3600
    provider.get_token()
    assert len(calls) == 2
    url, body = calls[0]
    assert url == "https://oauth2.googleapis.com/token"
    assert body is not None and b"grant_type=refresh_token" in body and b"refresh_token=ref" in body
    assert "ref" not in repr(provider)
