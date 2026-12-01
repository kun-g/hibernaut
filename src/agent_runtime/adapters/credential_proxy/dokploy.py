from __future__ import annotations

# External credential proxy for Dokploy on Linux. It runs as its own OS user and is the only process that can read the
# Dokploy API token. It answers two local accounts, each told by its uid (looked up in the kernel's socket table: any
# local user can reach a loopback port and read another's argv, where curl carries the token) and by its own token:
# - hb, whose every task holds hb's token: reads only, of the endpoints in READS, and only the fields in FIELDS come
#   back, so no password or environment variable leaves the proxy;
# - optionally a writer account, separate from hb: the only caller whose changes (POST) go through.

import argparse
import hmac
import ipaddress
import json
import os
import re
import socket
import stat
import sys
import urllib.error
import urllib.parse
import urllib.request
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any, cast

DEFAULT_PORT = 9200
DEFAULT_DIR = Path("/etc/hibernaut-dokploy-proxy")
_CALL = re.compile(r"/api/[A-Za-z]+\.[A-Za-z]+(\?[A-Za-z0-9_=&.%-]{0,1000})?")
_MAX_REQUEST_BYTES = 1024 * 1024
_MAX_RESPONSE_BYTES = 16 * 1024 * 1024
_TIMEOUT = 60.0

# What dokploy-api.sh reads and what the operations tools read to place a service in its environment.
READS = frozenset({
    "project.all", "project.one", "environment.one", "application.one", "compose.one", "postgres.one", "mysql.one",
    "mariadb.one", "mongo.one", "redis.one", "domain.byApplicationId", "deployment.all", "deployment.allByCompose",
    "docker.getContainers", "settings.health", "settings.getDokployVersion",
})
# The only keys that come back, at any depth. Settings that may hold a credential (env, buildArgs, passwords, git URLs,
# registries, mounts, commands) are not here, and SECRET_FIELD drops whatever looks like one even if it were. Nor is
# free text (descriptions, deployment titles, error messages): a person or Dokploy may have put a token in it.
FIELDS = frozenset({
    "projectId", "environmentId", "applicationId", "composeId", "postgresId", "mysqlId", "mariadbId", "mongoId",
    "redisId", "deploymentId", "domainId", "serverId", "containerId",
    "name", "appName", "isDefault",
    "status", "state", "applicationStatus", "composeStatus", "databaseStatus",
    "createdAt", "startedAt", "finishedAt",
    "project", "environment", "environments", "applications", "compose", "postgres", "mysql", "mariadb", "mongo",
    "redis",
    "host", "port", "https", "path", "certificateType", "domainType",
    "image", "ports", "sourceType", "branch", "buildType", "autoDeploy",
})
_ERROR_KINDS = {400: "bad_request", 401: "unauthorized", 403: "forbidden", 404: "not_found", 409: "conflict",
                413: "too_large", 429: "rate_limited"}


def error_summary(status: int) -> bytes:
    # What goes back for an error, whatever Dokploy wrote: the status and its kind only.
    kind = _ERROR_KINDS.get(status, "upstream_error" if status >= 500 else "client_error")
    return json.dumps({"error": kind, "status": status}).encode()
SECRET_FIELD = re.compile(r"(?i)pass|secret|token|key|credential|private|auth|env$|args|cert(?!ificateType)")
_URL_CREDENTIALS = re.compile(r"(?i)\b([a-z][a-z0-9+.-]*://)[^/\s@]+@")


def filtered(value: object) -> object:
    if isinstance(value, dict):
        items = cast(dict[str, object], value).items()
        return {k: filtered(v) for k, v in items if k in FIELDS and not SECRET_FIELD.search(k)}
    if isinstance(value, list):
        return [filtered(v) for v in cast(list[object], value)]
    if isinstance(value, str):
        return _URL_CREDENTIALS.sub(r"\1<redacted>@", value)
    return value


class DokployProxyError(Exception):
    pass


@dataclass(frozen=True)
class DokployProxyConfig:
    base_url: str
    # The hb user's uid: reads only.
    allowed_uid: int
    port: int = DEFAULT_PORT
    # The writer account's uid, never hb's; None: nothing changes through the proxy.
    writer_uid: int | None = None
    token_file: Path = DEFAULT_DIR / "token"
    client_token_file: Path = DEFAULT_DIR / "client.token"
    writer_token_file: Path = DEFAULT_DIR / "writer.token"


def _check_base_url(url: str) -> str:
    parsed = urllib.parse.urlsplit(url)
    host = parsed.hostname or ""
    try:
        loopback = ipaddress.ip_address(host).is_loopback
    except ValueError:
        loopback = host == "localhost"
    # Plain http only to a server on this machine (the acceptance test's fake Dokploy); the token must not cross a
    # network in clear.
    if parsed.scheme != "https" and not (parsed.scheme == "http" and loopback):
        raise DokployProxyError(f"BASE_URL must be https (http only on loopback), got {url!r}")
    if parsed.path not in ("", "/") or parsed.query or parsed.fragment or parsed.username:
        raise DokployProxyError(f"BASE_URL must be scheme://host[:port] only, got {url!r}")
    return url.rstrip("/")


def load_config(path: Path) -> DokployProxyConfig:
    values: dict[str, str] = {}
    for line in path.read_text().splitlines():
        line = line.strip()
        if not line or line.startswith("#"):
            continue
        key, sep, value = line.partition("=")
        if not sep:
            raise DokployProxyError(f"{path}: expected KEY=value, got {line!r}")
        values[key.strip()] = value.strip()
    unknown = set(values) - {"BASE_URL", "PORT", "ALLOWED_UID", "WRITER_UID", "TOKEN_FILE", "CLIENT_TOKEN_FILE",
                             "WRITER_TOKEN_FILE"}
    if unknown:
        raise DokployProxyError(f"{path}: unknown keys {', '.join(sorted(unknown))}")
    if "BASE_URL" not in values:
        raise DokployProxyError(f"{path}: BASE_URL is required")
    port = values.get("PORT", str(DEFAULT_PORT))
    if not port.isdigit() or not 0 < int(port) < 65536:
        raise DokployProxyError(f"{path}: PORT must be 1-65535, got {port!r}")
    # Without a uid the proxy cannot tell hb from any other local user: it does not start. Compared as numbers, so
    # one uid written two ways (01003 and 1003) cannot become a second account.
    uid = _uid(values.get("ALLOWED_UID", ""))
    if uid is None:
        raise DokployProxyError(f"{path}: ALLOWED_UID must be the hb user's uid, got {values.get('ALLOWED_UID')!r}")
    writer: int | None = None
    if "WRITER_UID" in values:
        writer = _uid(values["WRITER_UID"])
        if writer is None or writer == uid:
            raise DokployProxyError(f"{path}: WRITER_UID must be a uid other than ALLOWED_UID, "
                                    f"got {values['WRITER_UID']!r}")
    return DokployProxyConfig(
        base_url=_check_base_url(values["BASE_URL"]),
        allowed_uid=uid,
        port=int(port),
        writer_uid=writer,
        token_file=Path(values.get("TOKEN_FILE", str(DEFAULT_DIR / "token"))),
        client_token_file=Path(values.get("CLIENT_TOKEN_FILE", str(DEFAULT_DIR / "client.token"))),
        writer_token_file=Path(values.get("WRITER_TOKEN_FILE", str(DEFAULT_DIR / "writer.token"))),
    )


def _uid(text: str) -> int | None:
    # ASCII digits only (str.isdigit also takes other scripts' digits), within what a uid can be; None otherwise.
    if not re.fullmatch(r"[0-9]{1,10}", text):
        return None
    value = int(text)
    return value if value < 2**32 - 1 else None


def load_secret(path: Path, *, owner_uid: int) -> str:
    try:
        st = path.stat()
    except OSError as exc:
        raise DokployProxyError(f"{path} cannot be read: {exc.strerror}") from None
    if stat.S_IMODE(st.st_mode) not in (0o400, 0o600):
        raise DokployProxyError(f"{path} must be mode 0400 or 0600, is {stat.S_IMODE(st.st_mode):04o}")
    if st.st_uid != owner_uid:
        raise DokployProxyError(f"{path} must belong to uid {owner_uid}, belongs to {st.st_uid}")
    value = path.read_text().strip()
    if not value or "\n" in value:
        raise DokployProxyError(f"{path} is empty or has more than one line")
    return value


Address = tuple[str, int]
_TCP_TABLES = (Path("/proc/net/tcp"),)


def _hex(address: Address) -> str:
    # /proc/net/tcp writes an IPv4 address as its 32-bit word in host (little-endian) order, the port big-endian.
    return f"{socket.inet_aton(address[0])[::-1].hex().upper()}:{address[1]:04X}"


def peer_uid(client: Address, server: Address, *, tables: Sequence[Path] = _TCP_TABLES) -> int | None:
    # The uid owning the caller's end of the connection: the row whose local end is the caller and remote end us.
    want = (_hex(client), _hex(server))
    for table in tables:
        try:
            lines = table.read_text().splitlines()[1:]
        except OSError:
            continue
        for line in lines:
            fields = line.split()
            if len(fields) > 7 and (fields[1], fields[2]) == want and fields[7].isdigit():
                return int(fields[7])
    return None


class _NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, *args: Any, **kwargs: Any) -> None:
        return None


_opener = urllib.request.build_opener(_NoRedirect)


def serve(config: DokployProxyConfig, *, real_token: str, client_token: str, writer_token: str | None = None,
          uid_of: Callable[[Address, Address], int | None] = peer_uid) -> ThreadingHTTPServer:
    if (config.writer_uid is None) != (writer_token is None):
        raise DokployProxyError("a writer account needs both WRITER_UID and its token")
    if config.writer_uid == config.allowed_uid:
        raise DokployProxyError("WRITER_UID must be a uid other than ALLOWED_UID")
    # uid -> (its token, whether it may change anything)
    callers = {config.allowed_uid: (client_token.encode(), False)}
    if config.writer_uid is not None and writer_token is not None:
        callers[config.writer_uid] = (writer_token.encode(), True)

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, format: str, *args: Any) -> None:
            pass

        def _reply(self, status: int, body: bytes, content_type: str = "text/plain; charset=utf-8") -> None:
            self.send_response(status)
            self.send_header("content-type", content_type)
            self.send_header("content-length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
            # Method, path and status only: never a header or a body.
            print(f"{self.command} {self.path.split('?', 1)[0]} {status}", file=sys.stderr, flush=True)

        def _forward(self) -> None:
            client, server = self.client_address, cast(Address, self.server.server_address)
            uid = uid_of((client[0], client[1]), (server[0], server[1]))
            caller = callers.get(uid) if uid is not None else None
            if caller is None:
                return self._reply(403, b"only the hb user and the writer account may call this proxy\n")
            expected, may_change = caller
            presented = (self.headers.get("x-api-key") or "").encode()
            if not hmac.compare_digest(presented, expected):
                return self._reply(401, b"missing or wrong token for this account\n")
            if not _CALL.fullmatch(self.path):
                return self._reply(400, b"only /api/<service>.<method> calls are forwarded\n")
            body: bytes | None = None
            if self.command == "GET" and self.path[len("/api/"):].split("?", 1)[0] not in READS:
                return self._reply(403, b"this endpoint is not on the proxy's read list\n")
            if self.command == "POST":
                if not may_change:
                    return self._reply(403, b"only the writer account may change Dokploy; hb reads only\n")
                size = int(self.headers.get("content-length") or 0)
                if not 0 <= size <= _MAX_REQUEST_BYTES:
                    return self._reply(413, b"request body too large\n")
                body = self.rfile.read(size)
            headers = {"x-api-key": real_token, "accept": "application/json"}
            if body is not None:
                headers["content-type"] = self.headers.get("content-type") or "application/json"
            request = urllib.request.Request(config.base_url + self.path, data=body, headers=headers,
                                             method=self.command)
            try:
                with _opener.open(request, timeout=_TIMEOUT) as response:
                    status, raw = response.status, response.read(_MAX_RESPONSE_BYTES + 1)
            except urllib.error.HTTPError as exc:
                exc.close()
                return self._reply(exc.code, error_summary(exc.code), "application/json")
            except (urllib.error.URLError, OSError):
                return self._reply(502, json.dumps({"error": "unreachable", "status": 502}).encode(),
                                   "application/json")
            if len(raw) > _MAX_RESPONSE_BYTES:
                return self._reply(502, b"Dokploy answer too large\n")
            if status >= 400:
                return self._reply(status, error_summary(status), "application/json")
            try:
                answer: object = json.loads(raw)
            except ValueError:
                # Only what can be filtered goes back.
                return self._reply(502, json.dumps({"error": "not_json", "status": status}).encode(),
                                   "application/json")
            self._reply(status, json.dumps(filtered(answer)).encode(), "application/json")

        do_GET = do_POST = _forward

        def _refuse(self) -> None:
            self._reply(405, b"only GET and POST\n")

        do_PUT = do_DELETE = do_PATCH = do_HEAD = _refuse

    server = ThreadingHTTPServer(("127.0.0.1", config.port), Handler)
    server.daemon_threads = True
    return server


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="python -m agent_runtime.adapters.credential_proxy.dokploy",
                                     description="Credential proxy for Dokploy (deploy/dokploy-proxy/README.md).")
    parser.add_argument("--config", required=True, type=Path, help="proxy.env with BASE_URL, PORT, ALLOWED_UID")
    parser.add_argument("--check", action="store_true", help="check the config and both token files, then exit")
    opts = parser.parse_args(argv)
    try:
        config = load_config(opts.config)
        real = load_secret(config.token_file, owner_uid=os.geteuid())
        client = load_secret(config.client_token_file, owner_uid=os.geteuid())
        writer = (load_secret(config.writer_token_file, owner_uid=os.geteuid())
                  if config.writer_uid is not None else None)
    except (OSError, DokployProxyError) as exc:
        print(f"dokploy-proxy: {exc}", file=sys.stderr)
        return 2
    mode = (f"uid {config.allowed_uid} reads, uid {config.writer_uid} changes" if config.writer_uid is not None
            else f"uid {config.allowed_uid} reads, no changes")
    if opts.check:
        print(f"dokploy-proxy: config ok; {config.base_url}, port {config.port}, {mode}", file=sys.stderr)
        return 0
    server = serve(config, real_token=real, client_token=client, writer_token=writer)
    print(f"dokploy-proxy: listening on http://127.0.0.1:{config.port} for {config.base_url}, {mode}",
          file=sys.stderr, flush=True)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
