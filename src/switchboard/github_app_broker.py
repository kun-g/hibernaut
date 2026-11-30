"""Hands out GitHub App installation tokens over a Unix socket, so the processes that use them never hold the App key.

Runs as its own system user (deploy/linux/install-github-app-broker.sh); only that user can read the key. A client
sends one JSON line {"repo": "owner/name"}. The broker checks the caller's uid (SO_PEERCRED) against the allowed
users and the owner against the allowed owners, then answers {"token", "expires_at"} with an installation token
narrowed to that one repository, or {"error", "code"}.

    python -m switchboard.github_app_broker --config /etc/hibernaut-github-app/broker.env [--check]
"""

from __future__ import annotations

import argparse
import json
import os
import pwd
import socket
import socketserver
import stat
import struct
import sys
import time
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any, cast

from switchboard.github_app import GitHubAppError, GitHubAppTokenSource
from switchboard.http_client import HttpClient, UrllibHttpClient
from switchboard.rs256 import RsaKeyError, RsaPrivateKey, load_private_key

DEFAULT_SOCKET = "/run/hibernaut-github-app/broker.sock"
_MAX_REQUEST = 4096


class BrokerError(RuntimeError):
    pass


class BrokerRefused(BrokerError):
    def __init__(self, message: str, code: str) -> None:
        super().__init__(message)
        self.code = code


@dataclass(frozen=True, slots=True)
class BrokerConfig:
    app_id: str
    key_file: Path
    owners: tuple[str, ...]
    allowed_uids: tuple[int, ...]
    socket_path: Path = Path(DEFAULT_SOCKET)
    api_url: str = "https://api.github.com"
    # Empty: every permission the installation grants, still narrowed to the one repository.
    permissions: tuple[tuple[str, str], ...] = ()


def read_env_file(path: Path) -> dict[str, str]:
    values: dict[str, str] = {}
    for raw in path.read_text(encoding="utf-8").splitlines():
        line = raw.strip()
        if not line or line.startswith("#"):
            continue
        key, sep, value = line.removeprefix("export ").partition("=")
        if sep:
            values[key.strip()] = value.strip().strip("'\"")
    return values


def _uid(user: str) -> int:
    if user.isdigit():
        return int(user)
    try:
        return pwd.getpwnam(user).pw_uid
    except KeyError:
        raise BrokerError(f"ALLOWED_USERS names {user!r}, which is not a user on this host") from None


def load_config(values: Mapping[str, str]) -> BrokerConfig:
    def need(key: str) -> str:
        value = values.get(key, "").strip()
        if not value:
            raise BrokerError(f"{key} is not set")
        return value

    def items(key: str) -> list[str]:
        return [item.strip() for item in values.get(key, "").split(",") if item.strip()]

    permissions: list[tuple[str, str]] = []
    for item in items("PERMISSIONS"):
        name, sep, level = item.partition(":")
        if not (sep and name.strip() and level.strip()):
            raise BrokerError(f"PERMISSIONS entry {item!r} is not name:level")
        permissions.append((name.strip(), level.strip()))
    owners = tuple(owner.lower() for owner in items("OWNERS"))
    users = items("ALLOWED_USERS")
    if not owners:
        raise BrokerError("OWNERS is not set")
    if not users:
        raise BrokerError("ALLOWED_USERS is not set")
    return BrokerConfig(
        app_id=need("APP_ID"),
        key_file=Path(need("KEY_FILE")),
        owners=owners,
        allowed_uids=tuple(_uid(user) for user in users),
        socket_path=Path(values.get("SOCKET", "").strip() or DEFAULT_SOCKET),
        api_url=values.get("API_URL", "").strip() or "https://api.github.com",
        permissions=tuple(permissions),
    )


def load_key(path: Path, *, owner_uid: int | None = None) -> RsaPrivateKey:
    owner_uid = os.geteuid() if owner_uid is None else owner_uid
    try:
        info = path.stat()
    except OSError as exc:
        raise BrokerError(f"cannot read the App private key file {path}: {exc.strerror}") from None
    if info.st_uid != owner_uid:
        raise BrokerError(f"{path} must belong to the broker's user (uid {owner_uid}), not uid {info.st_uid}")
    # Exactly what install-github-app-broker.sh accepts: an executable or setuid key file is a mistake worth stopping on.
    if stat.S_IMODE(info.st_mode) not in (0o400, 0o600):
        raise BrokerError(f"{path} must be readable by its owner only (0400 or 0600), not {stat.S_IMODE(info.st_mode):04o}")
    try:
        return load_private_key(path.read_text(encoding="utf-8"))
    except (OSError, RsaKeyError) as exc:
        # The key never appears in diagnostics, only why it could not be used.
        raise BrokerError(f"the App private key in {path} is unusable ({type(exc).__name__})") from None


def peer_uid(conn: socket.socket) -> int:
    if hasattr(socket, "SO_PEERCRED"):
        raw = conn.getsockopt(socket.SOL_SOCKET, socket.SO_PEERCRED, struct.calcsize("iII"))
        return struct.unpack("iII", raw)[1]
    # macOS (tests only): getsockopt(SOL_LOCAL, LOCAL_PEERCRED) returns struct xucred {u_int version; uid_t uid; ...}.
    raw = conn.getsockopt(0, 0x001, 76)
    return struct.unpack_from("II", raw)[1]


class Broker:
    def __init__(self, config: BrokerConfig, key: RsaPrivateKey, *, http: HttpClient | None = None,
                 now: Callable[[], float] = time.time) -> None:
        self.config = config
        self._source = GitHubAppTokenSource(
            http or UrllibHttpClient(timeout_seconds=20.0), app_id=config.app_id, key=key,
            allowed_owners=config.owners, api_base=config.api_url,
            permissions=dict(config.permissions) or None, user_agent="hibernaut-github-app-broker", now=now)

    def answer(self, uid: int, request: bytes) -> dict[str, Any]:
        if uid not in self.config.allowed_uids:
            return {"error": f"uid {uid} may not ask for GitHub App tokens", "code": "forbidden"}
        try:
            body = json.loads(request)
        except ValueError:
            return {"error": "request is not JSON", "code": "bad_request"}
        repo = cast(dict[str, Any], body).get("repo") if isinstance(body, dict) else None
        owner, _, name = repo.partition("/") if isinstance(repo, str) else ("", "", "")
        if not owner or not name or "/" in name:
            return {"error": "request needs repo: owner/name", "code": "bad_request"}
        if owner.lower() not in self.config.owners:
            return {"error": f"{repo} is outside the App's owners ({', '.join(self.config.owners)})",
                    "code": "outside"}
        try:
            token, expires_at = self._source.token_with_expiry(f"{owner}/{name}")
        except GitHubAppError as exc:
            return {"error": str(exc), "code": "github", "retryable": exc.retryable}
        return {"token": token, "expires_at": expires_at}


class _Server(socketserver.ThreadingUnixStreamServer):
    daemon_threads = True
    broker: Broker


class _Handler(socketserver.StreamRequestHandler):
    timeout = 10

    def handle(self) -> None:
        server = cast(_Server, self.server)
        conn = cast(socket.socket, self.request)
        try:
            line = self.rfile.readline(_MAX_REQUEST + 1)
        except OSError:
            return
        reply = server.broker.answer(peer_uid(conn), line)
        self.wfile.write(json.dumps(reply).encode("utf-8") + b"\n")


def serve(broker: Broker, *, ready: Callable[[_Server], None] | None = None) -> None:
    path = broker.config.socket_path
    path.unlink(missing_ok=True)
    with _Server(str(path), _Handler) as server:
        server.broker = broker
        # Anyone may connect; only the allowed uids get an answer other than "forbidden".
        os.chmod(path, 0o666)
        if ready is not None:
            ready(server)
        server.serve_forever(poll_interval=0.2)


def fetch_token(socket_path: str | Path, repo: str, *, timeout: float = 30.0) -> tuple[str, float]:
    with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as conn:
        conn.settimeout(timeout)
        try:
            conn.connect(str(socket_path))
            conn.sendall(json.dumps({"repo": repo}).encode("utf-8") + b"\n")
            data = b""
            while not data.endswith(b"\n"):
                chunk = conn.recv(65536)
                if not chunk:
                    break
                data += chunk
        except OSError as exc:
            raise BrokerError(f"cannot reach the GitHub App broker at {socket_path}: "
                              f"{exc.strerror or type(exc).__name__}") from None
    try:
        reply = cast(dict[str, Any], json.loads(data))
    except ValueError:
        raise BrokerError(f"the GitHub App broker at {socket_path} sent no answer") from None
    if "error" in reply:
        raise BrokerRefused(str(reply["error"]), str(reply.get("code", "")))
    token, expires_at = reply.get("token"), reply.get("expires_at")
    if not isinstance(token, str) or not isinstance(expires_at, (int, float)):
        raise BrokerError("the GitHub App broker sent a malformed answer")
    return token, float(expires_at)


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--config", type=Path, required=True)
    parser.add_argument("--check", action="store_true", help="validate the config and key, then exit")
    args = parser.parse_args(argv)
    try:
        config = load_config(read_env_file(args.config))
        key = load_key(config.key_file)
    except (OSError, BrokerError) as exc:
        sys.stderr.write(f"github-app-broker: {exc}\n")
        return 1
    if args.check:
        print(f"OK app={config.app_id} owners={','.join(config.owners)} "
              f"uids={','.join(map(str, config.allowed_uids))} socket={config.socket_path}")
        return 0
    serve(Broker(config, key))
    return 0


if __name__ == "__main__":
    sys.exit(main())
