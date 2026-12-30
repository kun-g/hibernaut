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

from connector_hub.sanitize import (
    is_github_upstream,
    redact_raw_github_tokens,
    sanitize_github_response,
)

_HUB_VERSION = "1.0.1"


@dataclass(frozen=True, slots=True)
class UpstreamConfig:
    name: str
    url: str
    health_url: str = ""
    token_env: str = ""
    timeout_seconds: float = 15.0
    headers: tuple[tuple[str, str], ...] = ()
    folder: str = ""
    subfolders: tuple[tuple[str, tuple[str, ...]], ...] = ()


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
            subfolders_raw = e.get("subfolders")
            subfolders_parsed: list[tuple[str, tuple[str, ...]]] = []
            if isinstance(subfolders_raw, dict):
                for sf_name, kw_list in cast(dict[str, Any], subfolders_raw).items():
                    if isinstance(kw_list, list):
                        kws = tuple(str(k).strip().lower() for k in cast(list[object], kw_list) if str(k).strip())
                        if kws:
                            subfolders_parsed.append((str(sf_name).strip("/"), kws))
            parsed.append(
                UpstreamConfig(
                    name=name,
                    url=url,
                    health_url=str(e.get("health_url", "")).strip(),
                    token_env=str(e.get("token_env", "")).strip(),
                    timeout_seconds=float(e.get("timeout_seconds", 15.0)),
                    headers=tuple(extra_headers),
                    folder=str(e.get("folder", "")).strip().strip("/"),
                    subfolders=tuple(subfolders_parsed),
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
                "clientInfo": {"name": "connector-hub", "version": _HUB_VERSION},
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


_TREE_GROUP = "__tree__"

_TREE_META_TOOLS: list[dict[str, Any]] = [
    {
        "name": "hub_ls",
        "description": (
            "Browse ConnectorHub tools like folders or search by keyword. "
            "Call with empty path to list top-level folders, pass a folder path (e.g. 'google' or 'google/gmail') "
            "to expand subfolders/tools, or pass 'query' to search across all folders."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "path": {"type": "string", "description": "Folder path to inspect, e.g. '', 'core', 'google/gmail'."},
                "query": {"type": "string", "description": "Optional keyword to search tool names and descriptions."},
            },
            "additionalProperties": False,
        },
    },
    {
        "name": "hub_describe",
        "description": "Return the full description and JSON inputSchema for a tool by its full path (e.g. 'google/gmail/search_gmail_messages') or unique tool name.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "tool": {"type": "string", "description": "Full tool path or unique tool name."},
            },
            "required": ["tool"],
            "additionalProperties": False,
        },
    },
    {
        "name": "hub_call",
        "description": "Invoke a tool by its full path (e.g. 'github/get_me') or unique tool name with JSON arguments.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "tool": {"type": "string", "description": "Full tool path or unique tool name."},
                "arguments": {"type": "object", "description": "Arguments object matching the tool's inputSchema."},
            },
            "required": ["tool"],
            "additionalProperties": False,
        },
    },
]


@dataclass(slots=True)
class _TreeEntry:
    full_path: str
    folder: str
    group: str
    upstream: UpstreamConfig
    orig_name: str
    tool_def: dict[str, Any]
    summary: str


def _first_line(text: str) -> str:
    for line in text.splitlines():
        s = line.strip()
        if s:
            return s[:160]
    return ""


def _resolve_tool_folder(group: str, upstream: UpstreamConfig, group_size: int, orig_name: str) -> str:
    base = upstream.folder or (group if group_size == 1 else f"{group}/{upstream.name}")
    if not upstream.subfolders:
        return base
    lower = orig_name.lower()
    for sf_name, keywords in upstream.subfolders:
        if any(kw in lower for kw in keywords):
            return f"{base}/{sf_name}"
    return f"{base}/other"


def _escape_prom_label(value: str) -> str:
    return value.replace("\\", "\\\\").replace("\n", "\\n").replace('"', '\\"')


class _HubMetrics:
    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._requests: dict[tuple[str, str, str], int] = {}
        self._http_requests: dict[tuple[str, str, str], int] = {}
        self._http_duration_sum: dict[str, float] = {}
        self._http_duration_count: dict[str, int] = {}

    def record_request(self, group: str, tool: str, status: str) -> None:
        key = (group, tool, status)
        with self._lock:
            self._requests[key] = self._requests.get(key, 0) + 1

    def record_http(self, endpoint: str, method: str, status: int, duration_seconds: float) -> None:
        key = (endpoint, method, str(status))
        with self._lock:
            self._http_requests[key] = self._http_requests.get(key, 0) + 1
            self._http_duration_sum[endpoint] = self._http_duration_sum.get(endpoint, 0.0) + max(0.0, duration_seconds)
            self._http_duration_count[endpoint] = self._http_duration_count.get(endpoint, 0) + 1

    def render_prometheus(self) -> str:
        with self._lock:
            requests = sorted(self._requests.items())
            http_requests = sorted(self._http_requests.items())
            endpoints = sorted(self._http_duration_count)
            duration_sum = dict(self._http_duration_sum)
            duration_count = dict(self._http_duration_count)
        lines = [
            "# HELP connector_hub_requests_total Total MCP requests handled by connector-hub.",
            "# TYPE connector_hub_requests_total counter",
        ]
        for (group, tool, status), count in requests:
            lines.append(
                f'connector_hub_requests_total{{group="{_escape_prom_label(group)}",'
                f'tool="{_escape_prom_label(tool)}",status="{_escape_prom_label(status)}"}} {count}'
            )
        lines.extend([
            "# HELP connector_hub_http_requests_total Total HTTP requests handled by connector-hub.",
            "# TYPE connector_hub_http_requests_total counter",
        ])
        for (endpoint, method, status), count in http_requests:
            lines.append(
                f'connector_hub_http_requests_total{{endpoint="{_escape_prom_label(endpoint)}",'
                f'method="{_escape_prom_label(method)}",status="{_escape_prom_label(status)}"}} {count}'
            )
        lines.extend([
            "# HELP connector_hub_http_request_duration_seconds Duration of HTTP requests handled by connector-hub in seconds.",
            "# TYPE connector_hub_http_request_duration_seconds summary",
        ])
        for endpoint in endpoints:
            esc = _escape_prom_label(endpoint)
            lines.append(
                f'connector_hub_http_request_duration_seconds_sum{{endpoint="{esc}"}} {duration_sum[endpoint]:.6f}'
            )
            lines.append(
                f'connector_hub_http_request_duration_seconds_count{{endpoint="{esc}"}} {duration_count[endpoint]}'
            )
        return "\n".join(lines) + "\n"


def _rpc_status(resp: Mapping[str, Any]) -> str:
    if "error" in resp:
        return "error"
    result = resp.get("result")
    if isinstance(result, dict) and cast(dict[str, Any], result).get("isError"):
        return "error"
    return "ok"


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
        self.metrics = _HubMetrics()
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

    def build_tree_entries(self, *, force: bool = False) -> list[_TreeEntry]:
        entries: list[_TreeEntry] = []
        group_names = list(self.hub_config.groups.keys())
        with concurrent.futures.ThreadPoolExecutor(max_workers=max(1, len(group_names))) as pool:
            futs = {grp: pool.submit(self.refresh_group, grp, force=force) for grp in group_names}
            for grp, fut in futs.items():
                tools, routing = fut.result()
                group_size = len(self.hub_config.groups[grp])
                for tool in tools:
                    exposed = str(tool.get("name", "")).strip()
                    target = routing.get(exposed)
                    if target is None:
                        continue
                    upstream, orig_name = target
                    folder = _resolve_tool_folder(grp, upstream, group_size, orig_name)
                    full_path = f"{folder}/{orig_name}"
                    summary = _first_line(str(tool.get("description", "")))
                    entries.append(
                        _TreeEntry(
                            full_path=full_path,
                            folder=folder,
                            group=grp,
                            upstream=upstream,
                            orig_name=orig_name,
                            tool_def=tool,
                            summary=summary,
                        )
                    )
        return entries

    def _resolve_tree_entry(self, tool_ref: str) -> tuple[_TreeEntry | None, str | None]:
        ref = tool_ref.strip().strip("/")
        if not ref:
            return None, "tool parameter is required"
        for force in (False, True):
            entries = self.build_tree_entries(force=force)
            by_full = {e.full_path: e for e in entries}
            if ref in by_full:
                return by_full[ref], None
            matches = [e for e in entries if e.orig_name == ref]
            if len(matches) == 1:
                return matches[0], None
            if len(matches) > 1:
                paths = ", ".join(m.full_path for m in matches[:10])
                return None, f"ambiguous tool name {ref!r}; use full path: {paths}"
        return None, f"unknown tool: {ref}"

    def call_upstream_tool(
        self,
        req_id: Any,
        group_name: str,
        upstream: UpstreamConfig,
        params: Mapping[str, Any],
    ) -> dict[str, Any]:
        is_github = is_github_upstream(group_name, upstream.name, upstream.url)
        tool_label = str(params.get("name", "")).strip() or "__unknown__"
        try:
            up_resp = _rpc_post(
                upstream,
                {
                    "jsonrpc": "2.0",
                    "id": req_id,
                    "method": "tools/call",
                    "params": dict(params),
                },
                self.hub_env,
                self.upstream_sessions,
            )
            if up_resp is not None:
                up_resp["id"] = req_id
                resp = sanitize_github_response(up_resp) if is_github else up_resp
                self.metrics.record_request(group_name, tool_label, _rpc_status(resp))
                return resp
            self.metrics.record_request(group_name, tool_label, "error")
            return {
                "jsonrpc": "2.0",
                "id": req_id,
                "error": {"code": -32603, "message": "empty upstream response"},
            }
        except Exception as exc:  # noqa: BLE001
            self.metrics.record_request(group_name, tool_label, "error")
            detail = redact_raw_github_tokens(str(exc)) if is_github else str(exc)
            return {
                "jsonrpc": "2.0",
                "id": req_id,
                "error": {"code": -32603, "message": f"upstream {upstream.name} error: {detail}"},
            }

    def handle_tree_tool_call(self, req_id: Any, tool_name: str, arguments: Mapping[str, Any]) -> dict[str, Any]:
        if tool_name == "hub_ls":
            req_path = str(arguments.get("path", "") or "").strip().strip("/")
            query = str(arguments.get("query", "") or "").strip().lower()
            entries = self.build_tree_entries(force=False)
            if query:
                hits = [
                    {"path": e.full_path, "summary": e.summary}
                    for e in entries
                    if query in e.full_path.lower() or query in e.summary.lower()
                ]
                self.metrics.record_request("tree", "hub_ls", "ok")
                return {
                    "jsonrpc": "2.0",
                    "id": req_id,
                    "result": {
                        "content": [{"type": "text", "text": json.dumps({"query": query, "count": len(hits), "matches": hits}, ensure_ascii=False, indent=2)}],
                        "isError": False,
                    },
                }

            child_counts: dict[str, int] = {}
            direct_tools: list[dict[str, str]] = []
            prefix = f"{req_path}/" if req_path else ""
            for e in entries:
                if e.folder == req_path:
                    direct_tools.append({"path": e.full_path, "name": e.orig_name, "summary": e.summary})
                elif not req_path or e.folder.startswith(prefix):
                    rest = e.folder[len(prefix) :]
                    child = rest.split("/", 1)[0]
                    child_full = f"{prefix}{child}"
                    child_counts[child_full] = child_counts.get(child_full, 0) + 1

            payload: dict[str, Any] = {
                "path": req_path or "/",
                "folders": [{"path": k, "tool_count": v} for k, v in sorted(child_counts.items())],
                "tools": sorted(direct_tools, key=lambda x: x["name"]),
            }
            self.metrics.record_request("tree", "hub_ls", "ok")
            return {
                "jsonrpc": "2.0",
                "id": req_id,
                "result": {
                    "content": [{"type": "text", "text": json.dumps(payload, ensure_ascii=False, indent=2)}],
                    "isError": False,
                },
            }

        if tool_name == "hub_describe":
            entry, err = self._resolve_tree_entry(str(arguments.get("tool", "")))
            if entry is None:
                self.metrics.record_request("tree", "hub_describe", "not_found")
                return {
                    "jsonrpc": "2.0",
                    "id": req_id,
                    "result": {"content": [{"type": "text", "text": err or "not found"}], "isError": True},
                }
            desc_payload = {
                "path": entry.full_path,
                "name": entry.orig_name,
                "description": entry.tool_def.get("description", ""),
                "inputSchema": entry.tool_def.get("inputSchema", {}),
            }
            self.metrics.record_request("tree", "hub_describe", "ok")
            return {
                "jsonrpc": "2.0",
                "id": req_id,
                "result": {
                    "content": [{"type": "text", "text": json.dumps(desc_payload, ensure_ascii=False, indent=2)}],
                    "isError": False,
                },
            }

        if tool_name == "hub_call":
            entry, err = self._resolve_tree_entry(str(arguments.get("tool", "")))
            if entry is None:
                self.metrics.record_request("tree", "hub_call", "not_found")
                return {
                    "jsonrpc": "2.0",
                    "id": req_id,
                    "result": {"content": [{"type": "text", "text": err or "not found"}], "isError": True},
                }
            raw_args = arguments.get("arguments")
            fwd_args = cast(dict[str, Any], raw_args) if isinstance(raw_args, dict) else {}
            return self.call_upstream_tool(
                req_id,
                entry.group,
                entry.upstream,
                {"name": entry.orig_name, "arguments": fwd_args},
            )

        self.metrics.record_request("tree", "__unknown__", "not_found")
        return {
            "jsonrpc": "2.0",
            "id": req_id,
            "error": {"code": -32601, "message": f"unknown tree meta-tool: {tool_name}"},
        }


class _HubHandler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    _status_code: int = 500

    def log_message(self, format: str, *args: Any) -> None:  # noqa: A002
        return

    def send_response(self, code: int, message: str | None = None) -> None:
        self._status_code = int(code)
        super().send_response(code, message)

    def _srv(self) -> _HubHTTPServer:
        return cast(_HubHTTPServer, self.server)

    def _send_bytes(self, status: int, data: bytes, content_type: str) -> None:
        self.send_response(status)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        if data:
            self.wfile.write(data)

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
        if path == "/mcp/tree":
            return _TREE_GROUP
        if path.startswith("/mcp/"):
            grp = path[5:]
            if grp in cfg.groups:
                return grp
        return None

    def _normalize_http_endpoint(self, method: str) -> str:
        path = self.path.split("?", 1)[0].rstrip("/") or "/"
        if method == "GET":
            if path in ("/healthz", "/mcp/healthz"):
                return "/healthz"
            if path == "/metrics":
                return "/metrics"
            return "/other"
        if path in ("/", "/mcp"):
            return "/mcp"
        if path == "/mcp/tree":
            return "/mcp/tree"
        if path.startswith("/mcp/") and path[5:] in self._srv().hub_config.groups:
            return f"/mcp/{path[5:]}"
        return "/other"

    def do_GET(self) -> None:
        t0 = time.monotonic()
        self._status_code = 500
        path = self.path.split("?", 1)[0].rstrip("/") or "/"
        if path == "/metrics":
            body = self._srv().metrics.render_prometheus().encode("utf-8")
            self._send_bytes(200, body, "text/plain; version=0.0.4; charset=utf-8")
            return
        endpoint = self._normalize_http_endpoint("GET")
        try:
            if path in ("/healthz", "/mcp/healthz"):
                ok_all, details = self._srv().check_health()
                self._send_json(200 if ok_all else 503, {"status": "ok" if ok_all else "degraded", "groups": details})
                return
            self._send_json(404, {"error": "not found"})
        finally:
            self._srv().metrics.record_http(endpoint, "GET", self._status_code, time.monotonic() - t0)

    def do_DELETE(self) -> None:
        t0 = time.monotonic()
        self._status_code = 500
        endpoint = self._normalize_http_endpoint("DELETE")
        try:
            if not self._authorized():
                self._send_json(401, {"error": "unauthorized"})
                return
            self._send_json(204, None)
        finally:
            self._srv().metrics.record_http(endpoint, "DELETE", self._status_code, time.monotonic() - t0)

    def do_POST(self) -> None:
        t0 = time.monotonic()
        self._status_code = 500
        srv = self._srv()
        endpoint = self._normalize_http_endpoint("POST")
        try:
            group = self._resolve_group()
            if group is None:
                self.close_connection = True
                self._send_json(404, {"error": "unknown mcp group"})
                return
            if not self._authorized():
                self.close_connection = True
                self._send_json(401, {"error": "unauthorized"})
                return
            try:
                length = int(self.headers.get("Content-Length") or "0")
            except ValueError:
                self.close_connection = True
                self._send_json(400, {"error": "invalid Content-Length"})
                return
            if length <= 0 or length > srv.hub_config.max_body_bytes:
                self.close_connection = True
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
            metric_group = "tree" if group == _TREE_GROUP else group

            if "id" not in req_map or method.startswith("notifications/"):
                self._send_json(202, None)
                return

            if method == "initialize":
                proto = str(params.get("protocolVersion") or "2025-03-26")
                srv.metrics.record_request(metric_group, "__initialize__", "ok")
                self._send_json(
                    200,
                    {
                        "jsonrpc": "2.0",
                        "id": req_id,
                        "result": {
                            "protocolVersion": proto,
                            "capabilities": {"tools": {"listChanged": False}},
                            "serverInfo": {"name": f"connector-hub-{group}", "version": _HUB_VERSION},
                        },
                    },
                )
                return

            if method == "ping":
                srv.metrics.record_request(metric_group, "__ping__", "ok")
                self._send_json(200, {"jsonrpc": "2.0", "id": req_id, "result": {}})
                return

            if method == "tools/list":
                if group == _TREE_GROUP:
                    srv.metrics.record_request("tree", "__tools_list__", "ok")
                    self._send_json(200, {"jsonrpc": "2.0", "id": req_id, "result": {"tools": _TREE_META_TOOLS}})
                    return
                tools, _ = srv.refresh_group(group, force=False)
                srv.metrics.record_request(metric_group, "__tools_list__", "ok")
                self._send_json(200, {"jsonrpc": "2.0", "id": req_id, "result": {"tools": tools}})
                return

            if method == "tools/call":
                tool_name = str(params.get("name", ""))
                if group == _TREE_GROUP:
                    args_raw = params.get("arguments")
                    args_map = cast(dict[str, Any], args_raw) if isinstance(args_raw, dict) else {}
                    self._send_json(200, srv.handle_tree_tool_call(req_id, tool_name, args_map))
                    return
                _, routing = srv.refresh_group(group, force=False)
                target = routing.get(tool_name)
                if target is None:
                    _, routing = srv.refresh_group(group, force=True)
                    target = routing.get(tool_name)
                if target is None:
                    srv.metrics.record_request(metric_group, "__unknown__", "not_found")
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
                self._send_json(200, srv.call_upstream_tool(req_id, group, upstream, fwd_params))
                return

            srv.metrics.record_request(metric_group, "__unsupported__", "error")
            self._send_json(
                200,
                {
                    "jsonrpc": "2.0",
                    "id": req_id,
                    "error": {"code": -32601, "message": f"method not supported: {method}"},
                },
            )
        finally:
            srv.metrics.record_http(endpoint, "POST", self._status_code, time.monotonic() - t0)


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
