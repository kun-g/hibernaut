from __future__ import annotations

# External credential proxy for Dokploy on Linux. It runs as its own OS user and is the only process that can read the
# Dokploy API token. Callers on loopback present a local client token in x-api-key; the proxy swaps it for the real one
# and forwards /api/<service>.<method> calls to Dokploy. Until the cutover it forwards reads only. Every local user can
# reach a loopback port and read another user's argv (where curl carries the client token), so on Linux the proxy
# also answers only the hb user's uid, looked up in the kernel's socket table.

import argparse
import hmac
import ipaddress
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


class DokployProxyError(Exception):
    pass


@dataclass(frozen=True)
class DokployProxyConfig:
    base_url: str
    port: int = DEFAULT_PORT
    allow_changes: bool = False
    token_file: Path = DEFAULT_DIR / "token"
    client_token_file: Path = DEFAULT_DIR / "client.token"
    # The hb user's uid; None answers any local user holding the client token (tests only: the installer sets it).
    allowed_uid: int | None = None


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
    unknown = set(values) - {"BASE_URL", "PORT", "ALLOW_CHANGES", "TOKEN_FILE", "CLIENT_TOKEN_FILE", "ALLOWED_UID"}
    if unknown:
        raise DokployProxyError(f"{path}: unknown keys {', '.join(sorted(unknown))}")
    if "BASE_URL" not in values:
        raise DokployProxyError(f"{path}: BASE_URL is required")
    port = values.get("PORT", str(DEFAULT_PORT))
    if not port.isdigit() or not 0 < int(port) < 65536:
        raise DokployProxyError(f"{path}: PORT must be 1-65535, got {port!r}")
    allow = values.get("ALLOW_CHANGES", "0")
    if allow not in ("0", "1"):
        raise DokployProxyError(f"{path}: ALLOW_CHANGES must be 0 or 1, got {allow!r}")
    uid = values.get("ALLOWED_UID")
    if uid is not None and not uid.isdigit():
        raise DokployProxyError(f"{path}: ALLOWED_UID must be a uid, got {uid!r}")
    return DokployProxyConfig(
        allowed_uid=int(uid) if uid is not None else None,
        base_url=_check_base_url(values["BASE_URL"]),
        port=int(port),
        allow_changes=allow == "1",
        token_file=Path(values.get("TOKEN_FILE", str(DEFAULT_DIR / "token"))),
        client_token_file=Path(values.get("CLIENT_TOKEN_FILE", str(DEFAULT_DIR / "client.token"))),
    )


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


def serve(config: DokployProxyConfig, *, real_token: str, client_token: str,
          uid_of: Callable[[Address, Address], int | None] = peer_uid) -> ThreadingHTTPServer:
    expected = client_token.encode()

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
            if config.allowed_uid is not None:
                client, server = self.client_address, cast(Address, self.server.server_address)
                uid = uid_of((client[0], client[1]), (server[0], server[1]))
                if uid != config.allowed_uid:
                    return self._reply(403, b"only the hb user may call this proxy\n")
            presented = (self.headers.get("x-api-key") or "").encode()
            if not hmac.compare_digest(presented, expected):
                return self._reply(401, b"missing or wrong client token\n")
            if not _CALL.fullmatch(self.path):
                return self._reply(400, b"only /api/<service>.<method> calls are forwarded\n")
            body: bytes | None = None
            if self.command == "POST":
                if not config.allow_changes:
                    return self._reply(403, b"the Dokploy proxy is read-only until the cutover\n")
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
                    status, kind, raw = response.status, response.headers.get("content-type"), response.read(
                        _MAX_RESPONSE_BYTES + 1)
            except urllib.error.HTTPError as exc:
                status, kind, raw = exc.code, exc.headers.get("content-type"), exc.read(_MAX_RESPONSE_BYTES + 1)
            except (urllib.error.URLError, OSError) as exc:
                reason = exc.reason if isinstance(exc, urllib.error.URLError) else exc
                return self._reply(502, f"Dokploy unreachable: {type(reason).__name__}\n".encode())
            if len(raw) > _MAX_RESPONSE_BYTES:
                return self._reply(502, b"Dokploy answer too large\n")
            self._reply(status, raw, kind or "application/octet-stream")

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
    parser.add_argument("--config", required=True, type=Path, help="proxy.env with BASE_URL, PORT, ALLOW_CHANGES")
    parser.add_argument("--check", action="store_true", help="check the config and both token files, then exit")
    opts = parser.parse_args(argv)
    try:
        config = load_config(opts.config)
        real = load_secret(config.token_file, owner_uid=os.geteuid())
        client = load_secret(config.client_token_file, owner_uid=os.geteuid())
    except (OSError, DokployProxyError) as exc:
        print(f"dokploy-proxy: {exc}", file=sys.stderr)
        return 2
    mode = "reads and changes" if config.allow_changes else "reads only"
    if opts.check:
        print(f"dokploy-proxy: config ok; {config.base_url}, port {config.port}, {mode}", file=sys.stderr)
        return 0
    server = serve(config, real_token=real, client_token=client)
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
