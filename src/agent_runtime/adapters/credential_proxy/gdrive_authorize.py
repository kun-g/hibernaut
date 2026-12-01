from __future__ import annotations

# One-time sign-in for request uploads: a person signs in as the Google account that owns the requests/ folder,
# and this writes that account's refresh token (scope drive.file: only files this app creates) to a private file
# for the Drive proxy's `requests_credential_file`. Run by a person, never by Hibernaut.

import argparse
import base64
import hashlib
import json
import os
import secrets
import threading
import urllib.parse
import urllib.request
from collections.abc import Callable, Mapping, Sequence
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path
from typing import Any

from agent_runtime.adapters.credential_proxy.gdrive_queue import HttpRequestFn

DRIVE_FILE_SCOPE = "https://www.googleapis.com/auth/drive.file"
_AUTH_URI = "https://accounts.google.com/o/oauth2/v2/auth"
_TOKEN_URI = "https://oauth2.googleapis.com/token"
_REVOKE_URI = "https://oauth2.googleapis.com/revoke"
_FOLDER_MIME = "application/vnd.google-apps.folder"


class AuthorizeError(Exception):
    pass


def _http(method: str, url: str, headers: Mapping[str, str], body: bytes | None) -> bytes:
    req = urllib.request.Request(url, data=body, headers=dict(headers), method=method)
    with urllib.request.urlopen(req, timeout=30.0) as resp:  # noqa: S310
        return bytes(resp.read())


def _client(path: Path) -> dict[str, str]:
    # The client secret together with a refresh token is the whole credential; keep it as private as the token.
    st = path.stat()
    if st.st_mode & 0o077:
        raise AuthorizeError(f"{path} is readable by group or others; run chmod 600 on it first")
    if st.st_uid != os.geteuid():
        raise AuthorizeError(f"{path} is owned by uid {st.st_uid}, not by you (uid {os.geteuid()})")
    raw: dict[str, Any] = json.loads(path.read_text(encoding="utf-8"))
    section: dict[str, Any] = raw.get("installed") or raw.get("web") or raw
    if not section.get("client_id") or not section.get("client_secret"):
        raise AuthorizeError(f"{path} has no client_id / client_secret (download the OAuth client's JSON)")
    return {
        "client_id": str(section["client_id"]),
        "client_secret": str(section["client_secret"]),
        "auth_uri": str(section.get("auth_uri") or _AUTH_URI),
        "token_uri": str(section.get("token_uri") or _TOKEN_URI),
    }


def _wait_for_code(state: str, timeout: float, ready: Callable[[str], None]) -> str:
    got: dict[str, str] = {}

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, format: str, *args: Any) -> None:  # noqa: A002
            pass

        def do_GET(self) -> None:  # noqa: N802
            query = dict(urllib.parse.parse_qsl(urllib.parse.urlsplit(self.path).query))
            if query.get("state") == state and ("code" in query or "error" in query):
                got.update(query)
                text = "已收到授权，可以关掉此页。" if "code" in query else f"授权未完成：{query.get('error')}"
            else:
                text = "不是这次授权的回调。"
            body = text.encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "text/plain; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

    server = HTTPServer(("127.0.0.1", 0), Handler)
    server.timeout = 0.2
    try:
        ready(f"http://127.0.0.1:{server.server_address[1]}/")
        deadline = threading.Event()
        timer = threading.Timer(timeout, deadline.set)
        timer.start()
        try:
            while not got and not deadline.is_set():
                server.handle_request()
        finally:
            timer.cancel()
    finally:
        server.server_close()
    if "code" not in got:
        raise AuthorizeError(f"sign-in was not completed: {got.get('error', 'timed out')}")
    return got["code"]


def _revoke(http: HttpRequestFn, token: str) -> None:
    try:
        http("POST", _REVOKE_URI, {"Content-Type": "application/x-www-form-urlencoded"},
             urllib.parse.urlencode({"token": token}).encode("utf-8"))
    except Exception:  # noqa: BLE001
        print("could not revoke the grant; remove it at https://myaccount.google.com/connections", flush=True)


def authorize(
    client_secret_file: Path,
    out_file: Path,
    *,
    show_url: Callable[[str], None],
    login_hint: str = "",
    create_folder: str = "",
    http_request: HttpRequestFn | None = None,
    timeout: float = 600.0,
) -> str:
    # Returns the ID of the folder it created, or "".
    if out_file.exists():
        raise AuthorizeError(f"{out_file} already exists; move it away first")
    client = _client(client_secret_file)
    http = http_request or _http
    verifier = secrets.token_urlsafe(48)
    challenge = base64.urlsafe_b64encode(hashlib.sha256(verifier.encode("ascii")).digest()).rstrip(b"=").decode()
    state = secrets.token_urlsafe(16)
    redirect: dict[str, str] = {}

    def ready(redirect_uri: str) -> None:
        redirect["uri"] = redirect_uri
        params = {
            "client_id": client["client_id"],
            "redirect_uri": redirect_uri,
            "response_type": "code",
            "scope": DRIVE_FILE_SCOPE,
            "access_type": "offline",
            "prompt": "consent",
            "state": state,
            "code_challenge": challenge,
            "code_challenge_method": "S256",
            **({"login_hint": login_hint} if login_hint else {}),
        }
        show_url(f"{client['auth_uri']}?{urllib.parse.urlencode(params)}")

    code = _wait_for_code(state, timeout, ready)
    form = urllib.parse.urlencode(
        {
            "grant_type": "authorization_code",
            "code": code,
            "client_id": client["client_id"],
            "client_secret": client["client_secret"],
            "redirect_uri": redirect["uri"],
            "code_verifier": verifier,
        }
    ).encode("utf-8")
    reply = json.loads(http("POST", client["token_uri"], {"Content-Type": "application/x-www-form-urlencoded"}, form))
    if not reply.get("refresh_token"):
        raise AuthorizeError("Google returned no refresh token; remove the app's access in the account and retry")
    granted = set(str(reply.get("scope", "")).split())
    if granted != {DRIVE_FILE_SCOPE}:
        # A wider grant (an OAuth client reused for other scopes) would put more than drive.file in the proxy.
        _revoke(http, str(reply["refresh_token"]))
        if DRIVE_FILE_SCOPE not in granted:
            raise AuthorizeError("the drive.file permission was not granted; retry and tick it on the consent screen")
        raise AuthorizeError(f"Google granted more than drive.file ({' '.join(sorted(granted - {DRIVE_FILE_SCOPE}))}); "
                             "the grant was revoked and nothing was saved. Use an OAuth client made for this only")
    credential = {
        "type": "authorized_user",
        "client_id": client["client_id"],
        "client_secret": client["client_secret"],
        "refresh_token": str(reply["refresh_token"]),
        "token_uri": client["token_uri"],
    }
    fd = os.open(out_file, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    with os.fdopen(fd, "w", encoding="utf-8") as handle:
        json.dump(credential, handle)
    if not create_folder:
        return ""
    # drive.file reaches only what this app creates: the requests/ folder it writes into has to be one it made.
    body = json.dumps({"name": create_folder, "mimeType": _FOLDER_MIME}).encode("utf-8")
    headers = {"Authorization": f"Bearer {reply['access_token']}", "Content-Type": "application/json"}
    created = json.loads(http("POST", "https://www.googleapis.com/drive/v3/files?fields=id", headers, body))
    return str(created["id"])


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        prog="python -m agent_runtime.adapters.credential_proxy.gdrive_authorize",
        description="Sign in as the Google account that owns requests/ and save its drive.file refresh token.",
    )
    parser.add_argument("--client-secret", required=True, type=Path, help="the OAuth client JSON (Desktop app)")
    parser.add_argument("--out", required=True, type=Path, help="where to write the credential (mode 0600)")
    parser.add_argument("--login-hint", default="", help="the account's email, to preselect it on the sign-in page")
    parser.add_argument("--create-folder", default="", help="also create a folder with this name in My Drive")
    opts = parser.parse_args(argv)
    try:
        folder = authorize(
            opts.client_secret,
            opts.out,
            show_url=lambda url: print(f"Open this link in the browser signed in as that account:\n\n{url}\n", flush=True),
            login_hint=opts.login_hint,
            create_folder=opts.create_folder,
        )
    except (AuthorizeError, OSError, ValueError, KeyError) as exc:
        print(f"authorize failed: {exc}", flush=True)
        return 1
    print(f"credential written to {opts.out}")
    if folder:
        print(f"created folder '{opts.create_folder}' in My Drive: {folder}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
