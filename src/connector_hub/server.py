from __future__ import annotations

import concurrent.futures
import hmac
import json
import os
import sys
import threading
import time
import urllib.error
import urllib.request
from collections.abc import Mapping
from dataclasses import dataclass
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any, cast


@dataclass(frozen=True, slots=True)
class UpstreamConfig:
    name: str
    url: str
    health_url: str = ""
    token_env: str = ""
    timeout_seconds: float = 15.0
    headers: tuple[tuple[str, str], ...] = ()


@dataclass(frozen=True, slots=True)
class ConnectorHubConfig:
    default_group: str
    groups: Mapping[str, tuple[UpstreamConfig, ...]]
    cache_ttl_seconds: float = 60.0
    max_body_bytes: int = 1_048_576


def load_config(path: Path | str) -> ConnectorHubConfig:
    raw = json.loads(Path(path).read_text(encoding="utf-8"))
    if not isinstance(raw, dict):
        raise ValueError("ConnectorHub config must be a JSON object")
    raw_map = cast(dict[str, Any], raw)
    groups_raw = raw_map.get("groups")
    if not isinstance(groups_raw, dict) or not groups_raw:
        raise ValueError("ConnectorHub config requires a non-empty 'groups' object")
    groups: dict[str, tuple[UpstreamConfig, ...]] = {}
    for group_name, items in cast(dict[str, Any], groups_raw).items():
        if not isinstance(items, list):
            raise ValueError(f"group {group_name!r} must be a list of upstreams")
        parsed: list[UpstreamConfig] = []
        for entry in cast(list[object], items):
            if not isinstance(entry, dict):
                raise ValueError(f"upstream entry in {group_name!r} must be an object")
            e = cast(dict[str, Any], entry)
            name = str(e.get("name", "")).strip()
            url = str(e.get("url", "")).strip()
            if not name or not url:
                raise ValueError(f"upstream in {group_name!r} requires 'name' and 'url'")
            headers_raw = e.get("headers")
            extra_headers: list[tuple[str, str]] = []
            if isinstance(headers_raw, dict):
                for hk, hv in cast(dict[str, Any], headers_raw).items():
                    extra_headers.append((str(hk), str(hv)))
            parsed.append(
                UpstreamConfig(
                    name=name,
                    url=url,
                    health_url=str(e.get("health_url", "")).strip(),
                    token_env=str(e.get("token_env", "")).strip(),
                    timeout_seconds=float(e.get("timeout_seconds", 15.0)),
                    headers=tuple(extra_headers),
                )
            )
        groups[str(group_name)] = tuple(parsed)
    default_group = str(raw_map.get("default_group") or next(iter(groups)))
    if default_group not in groups:
        raise ValueError(f"default_group {default_group!r} not found in groups")
    return ConnectorHubConfig(
        default_group=default_group,
        groups=groups,
        cache_ttl_seconds=float(raw_map.get("cache_ttl_seconds", 60.0)),
        max_body_bytes=int(raw_map.get("max_body_bytes", 1_048_576)),
    )


def _parse_rpc_body(raw: bytes, content_type: str) -> dict[str, Any] | None:
    if not raw:
        return None
    text = raw.decode("utf-8", errors="replace").strip()
    if not text:
        return None
    if "text/event-stream" in content_type.lower() or text.startswith("event:") or text.startswith("data:"):
        last_obj: dict[str, Any] | None = None
        data_lines: list[str] = []
        for line in text.splitlines() + [""]:
            if line.startswith("data:"):
                data_lines.append(line[5:].lstrip())
            elif not line.strip() and data_lines:
                chunk = "\n".join(data_lines).strip()
                data_lines = []
                if not chunk or chunk == "[DONE]":
                    continue
                try:
                    parsed = json.loads(chunk)
                except json.JSONDecodeError:
                    continue
                if isinstance(parsed, dict):
                    obj = cast(dict[str, Any], parsed)
                    if "result" in obj or "error" in obj:
                        last_obj = obj
                    elif last_obj is None:
                        last_obj = obj
        return last_obj
    parsed = json.loads(text)
    return cast(dict[str, Any], parsed) if isinstance(parsed, dict) else None


class _UpstreamSessionManager:
    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._sessions: dict[str, str] = {}

    def get(self, key: str) -> str | None:
        with self._lock:
            return self._sessions.get(key)

    def set(self, key: str, session_id: str) -> None:
        with self._lock:
            self._sessions[key] = session_id

    def clear(self, key: str) -> None:
        with self._lock:
            self._sessions.pop(key, None)


def _build_upstream_headers(
    upstream: UpstreamConfig,
    environ: Mapping[str, str],
    session_id: str | None = None,
) -> dict[str, str]:
    token = environ.get(upstream.token_env, "").strip() if upstream.token_env else ""
    headers = {
        "Content-Type": "application/json",
        "Accept": "application/json, text/event-stream",
    }
    for hk, hv in upstream.headers:
        headers[hk] = hv
    if token:
        headers["Authorization"] = f"Bearer {token}"
    if session_id:
        headers["Mcp-Session-Id"] = session_id
    return headers


def _raw_rpc_post(
    upstream: UpstreamConfig,
    payload: Mapping[str, Any],
    environ: Mapping[str, str],
    session_id: str | None = None,
) -> tuple[dict[str, Any] | None, str | None]:
    headers = _build_upstream_headers(upstream, environ, session_id=session_id)
    req = urllib.request.Request(
        upstream.url,
        data=json.dumps(payload, ensure_ascii=False).encode("utf-8"),
        headers=headers,
        method="POST",
    )
    with urllib.request.urlopen(req, timeout=upstream.timeout_seconds) as resp:
        new_sid = resp.headers.get("Mcp-Session-Id") or resp.headers.get("mcp-session-id")
        ctype = resp.headers.get("Content-Type", "")
        raw = resp.read()
        return _parse_rpc_body(raw, ctype), (new_sid.strip() if new_sid else None)


def _initialize_upstream_session(
    upstream: UpstreamConfig,
    environ: Mapping[str, str],
    sessions: _UpstreamSessionManager,
) -> str | None:
    _, sid = _raw_rpc_post(
        upstream,
        {
            "jsonrpc": "2.0",
            "id": "hub-init",
            "method": "initialize",
            "params": {
                "protocolVersion": "2025-03-26",
                "capabilities": {},
                "clientInfo": {"name": "connector-hub", "version": "1.0.0"},
            },
        },
        environ,
        session_id=None,
    )
    if sid:
        sessions.set(upstream.url, sid)
        try:
            _raw_rpc_post(
                upstream,
                {"jsonrpc": "2.0", "method": "notifications/initialized", "params": {}},
                environ,
                session_id=sid,
            )
        except Exception:  # noqa: BLE001
            pass
    return sid


def _looks_like_session_error(body: Mapping[str, Any] | None) -> bool:
    if not body or "result" in body:
        return False
    err = body.get("error")
    if not isinstance(err, dict):
        return False
    msg = str(cast(dict[str, Any], err).get("message", "")).lower()
    return "session" in msg or "initializ" in msg


def _rpc_post(
    upstream: UpstreamConfig,
    payload: Mapping[str, Any],
    environ: Mapping[str, str],
    sessions: _UpstreamSessionManager | None = None,
) -> dict[str, Any] | None:
    sid = sessions.get(upstream.url) if sessions is not None else None
    try:
        body, new_sid = _raw_rpc_post(upstream, payload, environ, session_id=sid)
        if sessions is not None and new_sid:
            sessions.set(upstream.url, new_sid)
        if sessions is not None and _looks_like_session_error(body):
            sessions.clear(upstream.url)
            init_sid = _initialize_upstream_session(upstream, environ, sessions)
            if init_sid:
                body, updated_sid = _raw_rpc_post(upstream, payload, environ, session_id=init_sid)
                if updated_sid:
                    sessions.set(upstream.url, updated_sid)
        return body
    except urllib.error.HTTPError as exc:
        if sessions is None or exc.code not in (400, 404):
            raise
        sessions.clear(upstream.url)
        new_sid = _initialize_upstream_session(upstream, environ, sessions)
        if not new_sid:
            raise
        body, updated_sid = _raw_rpc_post(upstream, payload, environ, session_id=new_sid)
        if updated_sid:
            sessions.set(upstream.url, updated_sid)
        return body


class _HubHTTPServer(ThreadingHTTPServer):
    daemon_threads = True

    def __init__(
        self,
        addr: tuple[str, int],
        config: ConnectorHubConfig,
        token: str,
        environ: Mapping[str, str],
    ) -> None:
        self.hub_config = config
        self.hub_token = token
        self.hub_env = environ
        self.upstream_sessions = _UpstreamSessionManager()
        self._route_lock = threading.Lock()
        self._route_cache: dict[
            str, tuple[float, list[dict[str, Any]], dict[str, tuple[UpstreamConfig, str]]]
        ] = {}
        super().__init__(addr, _HubHandler)

    def refresh_group(
        self, group_name: str, *, force: bool = False
    ) -> tuple[list[dict[str, Any]], dict[str, tuple[UpstreamConfig, str]]]:
        now = time.monotonic()
        with self._route_lock:
            cached = self._route_cache.get(group_name)
            if not force and cached is not None and now < cached[0]:
                return cached[1], cached[2]

        upstreams = self.hub_config.groups.get(group_name, ())
        all_tools: list[dict[str, Any]] = []
        routing: dict[str, tuple[UpstreamConfig, str]] = {}
        seen_names: set[str] = set()

        def _fetch(u: UpstreamConfig) -> tuple[UpstreamConfig, list[dict[str, Any]]]:
            resp = _rpc_post(
                u,
                {"jsonrpc": "2.0", "id": 1, "method": "tools/list", "params": {}},
                self.hub_env,
                self.upstream_sessions,
            )
            if resp is None or not isinstance(resp.get("result"), dict):
                raise RuntimeError(f"unexpected tools/list response from {u.name}")
            tools_raw = cast(dict[str, Any], resp["result"]).get("tools", [])
            if not isinstance(tools_raw, list):
                raise RuntimeError(f"invalid tools list from {u.name}")
            return u, [cast(dict[str, Any], t) for t in cast(list[object], tools_raw) if isinstance(t, dict)]

        with concurrent.futures.ThreadPoolExecutor(max_workers=max(1, len(upstreams))) as pool:
            futs = [pool.submit(_fetch, u) for u in upstreams]
            for fut in futs:
                try:
                    upstream, tools = fut.result()
                except Exception as exc:  # noqa: BLE001
                    print(f"[connector-hub] tools/list failed: {exc!r}", file=sys.stderr, flush=True)
                    continue
                for tool in tools:
                    orig_name = str(tool.get("name", "")).strip()
                    if not orig_name:
                        continue
                    exposed = orig_name if orig_name not in seen_names else f"{upstream.name}__{orig_name}"
                    seen_names.add(exposed)
                    copied = dict(tool)
                    copied["name"] = exposed
                    all_tools.append(copied)
                    routing[exposed] = (upstream, orig_name)

        with self._route_lock:
            self._route_cache[group_name] = (
                time.monotonic() + self.hub_config.cache_ttl_seconds,
                all_tools,
                routing,
            )
        return all_tools, routing

    def check_health(self) -> tuple[bool, dict[str, dict[str, Any]]]:
        results: dict[str, dict[str, Any]] = {}
        ok_all = True
        for grp, upstreams in self.hub_config.groups.items():
            grp_res: dict[str, Any] = {}
            for u in upstreams:
                if not u.health_url:
                    grp_res[u.name] = {"ok": True, "detail": "no health_url"}
                    continue
                t0 = time.monotonic()
                try:
                    with urllib.request.urlopen(u.health_url, timeout=3) as resp:
                        is_ok = resp.status == 200
                        grp_res[u.name] = {
                            "ok": is_ok,
                            "status": resp.status,
                            "latency_ms": int((time.monotonic() - t0) * 1000),
                        }
                        if not is_ok:
                            ok_all = False
                except Exception as exc:  # noqa: BLE001
                    grp_res[u.name] = {"ok": False, "error": str(exc)}
                    ok_all = False
            results[grp] = grp_res
        return ok_all, results


class _HubHandler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, format: str, *args: Any) -> None:  # noqa: A002
        return

    def _srv(self) -> _HubHTTPServer:
        return cast(_HubHTTPServer, self.server)

    def _send_json(self, status: int, body: Mapping[str, Any] | None) -> None:
        data = b"" if body is None else json.dumps(body, ensure_ascii=False).encode("utf-8")
        self.send_response(status)
        if body is not None:
            self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        if data:
            self.wfile.write(data)

    def _authorized(self) -> bool:
        expected = self._srv().hub_token
        if not expected:
            return False
        auth = self.headers.get("Authorization", "")
        if not auth.startswith("Bearer "):
            return False
        supplied = auth[7:].strip()
        return hmac.compare_digest(expected.encode("utf-8"), supplied.encode("utf-8"))

    def _resolve_group(self) -> str | None:
        cfg = self._srv().hub_config
        path = self.path.split("?", 1)[0].rstrip("/")
        if path in ("", "/mcp"):
            return cfg.default_group
        if path.startswith("/mcp/"):
            grp = path[5:]
            if grp in cfg.groups:
                return grp
        return None

    def do_GET(self) -> None:
        path = self.path.split("?", 1)[0].rstrip("/")
        if path in ("/healthz", "/mcp/healthz"):
            ok_all, details = self._srv().check_health()
            self._send_json(200 if ok_all else 503, {"status": "ok" if ok_all else "degraded", "groups": details})
            return
        self._send_json(404, {"error": "not found"})

    def do_DELETE(self) -> None:
        if not self._authorized():
            self._send_json(401, {"error": "unauthorized"})
            return
        self._send_json(204, None)

    def do_POST(self) -> None:
        srv = self._srv()
        group = self._resolve_group()
        if group is None:
            self._send_json(404, {"error": "unknown mcp group"})
            return
        if not self._authorized():
            self._send_json(401, {"error": "unauthorized"})
            return
        try:
            length = int(self.headers.get("Content-Length") or "0")
        except ValueError:
            self._send_json(400, {"error": "invalid Content-Length"})
            return
        if length <= 0 or length > srv.hub_config.max_body_bytes:
            self._send_json(413 if length > srv.hub_config.max_body_bytes else 400, {"error": "invalid body size"})
            return
        raw = self.rfile.read(length)
        try:
            req = json.loads(raw.decode("utf-8"))
        except Exception:  # noqa: BLE001
            self._send_json(400, {"error": "invalid json"})
            return
        if not isinstance(req, dict):
            self._send_json(400, {"error": "json-rpc object expected"})
            return
        req_map = cast(dict[str, Any], req)
        req_id = req_map.get("id")
        method = str(req_map.get("method", ""))
        params_raw = req_map.get("params")
        params = cast(dict[str, Any], params_raw) if isinstance(params_raw, dict) else {}

        if "id" not in req_map or method.startswith("notifications/"):
            self._send_json(202, None)
            return

        if method == "initialize":
            proto = str(params.get("protocolVersion") or "2025-03-26")
            self._send_json(
                200,
                {
                    "jsonrpc": "2.0",
                    "id": req_id,
                    "result": {
                        "protocolVersion": proto,
                        "capabilities": {"tools": {"listChanged": False}},
                        "serverInfo": {"name": f"connector-hub-{group}", "version": "1.0.0"},
                    },
                },
            )
            return

        if method == "ping":
            self._send_json(200, {"jsonrpc": "2.0", "id": req_id, "result": {}})
            return

        if method == "tools/list":
            tools, _ = srv.refresh_group(group, force=False)
            self._send_json(200, {"jsonrpc": "2.0", "id": req_id, "result": {"tools": tools}})
            return

        if method == "tools/call":
            tool_name = str(params.get("name", ""))
            _, routing = srv.refresh_group(group, force=False)
            target = routing.get(tool_name)
            if target is None:
                _, routing = srv.refresh_group(group, force=True)
                target = routing.get(tool_name)
            if target is None:
                self._send_json(
                    200,
                    {
                        "jsonrpc": "2.0",
                        "id": req_id,
                        "error": {"code": -32601, "message": f"unknown tool: {tool_name}"},
                    },
                )
                return
            upstream, orig_name = target
            fwd_params = dict(params)
            fwd_params["name"] = orig_name
            try:
                up_resp = _rpc_post(
                    upstream,
                    {
                        "jsonrpc": "2.0",
                        "id": req_id,
                        "method": "tools/call",
                        "params": fwd_params,
                    },
                    srv.hub_env,
                    srv.upstream_sessions,
                )
                if up_resp is not None:
                    up_resp["id"] = req_id
                    self._send_json(200, up_resp)
                else:
                    self._send_json(
                        200,
                        {
                            "jsonrpc": "2.0",
                            "id": req_id,
                            "error": {"code": -32603, "message": "empty upstream response"},
                        },
                    )
            except Exception as exc:  # noqa: BLE001
                self._send_json(
                    200,
                    {
                        "jsonrpc": "2.0",
                        "id": req_id,
                        "error": {"code": -32603, "message": f"upstream {upstream.name} error: {exc}"},
                    },
                )
            return

        self._send_json(
            200,
            {
                "jsonrpc": "2.0",
                "id": req_id,
                "error": {"code": -32601, "message": f"method not supported: {method}"},
            },
        )


class ConnectorHubServer:
    def __init__(
        self,
        config: ConnectorHubConfig,
        *,
        host: str = "127.0.0.1",
        port: int = 8795,
        token: str | None = None,
        environ: Mapping[str, str] | None = None,
    ) -> None:
        env = os.environ if environ is None else environ
        resolved_token = (env.get("CONNECTOR_HUB_TOKEN", "") if token is None else token).strip()
        self._server = _HubHTTPServer((host, port), config, resolved_token, env)
        self._thread: threading.Thread | None = None

    @property
    def port(self) -> int:
        return int(self._server.server_address[1])

    def start(self) -> None:
        if self._thread is not None:
            return
        self._thread = threading.Thread(target=self._server.serve_forever, name="connector-hub", daemon=True)
        self._thread.start()

    def serve_forever(self) -> None:
        self._server.serve_forever()

    def close(self) -> None:
        self._server.shutdown()
        self._server.server_close()
        if self._thread is not None:
            self._thread.join(timeout=5.0)
            self._thread = None
