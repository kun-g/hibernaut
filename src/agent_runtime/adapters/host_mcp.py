from __future__ import annotations

import asyncio
import contextlib
import fcntl
import hashlib
import hmac
import json
import math
import os
import re
import secrets
import stat
import sys
import time
from collections.abc import AsyncGenerator, Awaitable, Callable
from dataclasses import dataclass
from pathlib import Path
from typing import Any, cast
from urllib.parse import urlsplit

from agent_runtime.adapters.credential_proxy.codex_mcp import CodexCredentialProxyClient
from agent_runtime.adapters.executor_cli.memory_mcp import ask
from agent_runtime.adapters.executor_cli.tool_socket import MAX_SOCKET_PATH, line_server, request_of
from agent_runtime.adapters.permissions import AutoModePermissionAdapter, read_private_token
from agent_runtime.core.ports import PermissionPort


@dataclass(frozen=True)
class Service:
    upstream: str
    tool: str
    description: str


SERVICES = {"scys": Service("scys-mcp", "contentSearch", "Search SCYS by keyword and return one result.")}
ALIAS = "hb_scys"


def private_profile(path: Path) -> Path:
    info = path.lstat()
    if not stat.S_ISDIR(info.st_mode) or info.st_uid != os.getuid() or info.st_mode & 0o077:
        raise ValueError("the host MCP profile must be an owner-only directory")
    return path.resolve()


def name_for(profile: Path) -> str:
    registry = json.loads((private_profile(profile) / "registry.json").read_text())
    name = registry["scys"]["name"]
    if not isinstance(name, str) or not re.fullmatch(r"[a-zA-Z0-9_-]+", name):
        raise ValueError("invalid MCP registration name")
    return name


def register(profile: Path, codex_home: Path, name: str, origin: str = "https://mcp.scys.com") -> None:
    if not re.fullmatch(r"[a-zA-Z0-9_-]+", name):
        raise ValueError("invalid MCP registration name")
    if len(os.fsencode(profile.resolve() / "host.sock")) > MAX_SOCKET_PATH:
        raise ValueError("use a shorter host MCP profile path")
    if not codex_home.is_absolute():
        raise ValueError("specify an absolute Codex home")
    url = urlsplit(origin)
    if origin != "https://mcp.scys.com" and not (url.scheme == "http" and url.hostname == "127.0.0.1"
            and url.port and origin == f"http://127.0.0.1:{url.port}"):
        raise ValueError("use the SCYS origin or a loopback fixture origin")
    profile.mkdir(mode=0o700)
    (profile / ".gitignore").write_text("*\n")
    (profile / "registry.json").write_text(json.dumps({"scys": {"codex_home": str(codex_home.resolve()), "name": name, "origin": origin}}))
    with os.fdopen(
        os.open(profile / "grant", os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600), "w"
    ) as grant:
        grant.write(secrets.token_urlsafe(32))


def approval_entry(profile: Path) -> dict[str, Any]:
    return {"command": sys.executable, "args": [
        "-I", "-m", "agent_runtime.app.main", "host-mcp", "claude-permission", str(private_profile(profile)),
    ]}


def entry(profile: Path, service: str) -> dict[str, Any]:
    return {"command": sys.executable, "args": [
        "-I", "-m", "agent_runtime.app.main", "host-mcp", "connect", str(private_profile(profile)), service,
    ]}


def error(text: str) -> dict[str, Any]:
    return {"isError": True, "content": [{"type": "text", "text": text}]}


def retry_seconds(value: Any, *, error_envelope: bool = False) -> int | None:
    if isinstance(value, str) and value.lstrip().startswith(("{", "[")):
        try:
            return retry_seconds(json.loads(value), error_envelope=error_envelope)
        except ValueError:
            return None
    if isinstance(value, dict):
        data = cast(dict[str, Any], value)
        error_envelope = error_envelope or data.get("isError") is True or data.get("code") == "MCP_RATE_LIMITED"
        delay = data.get("retryAfterSeconds") if error_envelope else None
        if isinstance(delay, (int, float)) and not isinstance(delay, bool) and math.isfinite(delay) and delay >= 0:
            return math.ceil(delay)
        for key in ("error", "data", "content", "text", "structuredContent", "_meta"):
            if key in data and (delay := retry_seconds(data[key], error_envelope=error_envelope or key == "error")) is not None:
                return delay
        return None
    if isinstance(value, list):
        return next((n for v in cast(list[Any], value) if (n := retry_seconds(v, error_envelope=error_envelope)) is not None), None)
    return None


def rate_limit(seconds: int) -> dict[str, Any]:
    return error(json.dumps({"code": "MCP_RATE_LIMITED", "retryAfterSeconds": seconds}))


class HostBroker:
    def __init__(self, profile: Path, clients: dict[str, CodexCredentialProxyClient], permissions: PermissionPort,
                 confirm: Callable[[str], Awaitable[bool]] | None = None):
        self.profile = profile
        self.clients = clients
        self.permissions = permissions
        self.lock = asyncio.Lock()
        self.confirm_lock = asyncio.Lock()
        self.confirm = confirm

    async def answer(self, line: bytes) -> dict[str, Any]:
        msg = request_of(line) or {}
        try:
            grant = read_private_token(self.profile / "grant")
            supplied = msg.get("grant")
            if not isinstance(supplied, str) or not hmac.compare_digest(grant.encode(), supplied.encode()):
                return error("Host grant refused")
            name = msg.get("service")
            service = SERVICES.get(name) if isinstance(name, str) else None
            args = msg.get("arguments")
            tool = msg.get("confirm_tool") if msg.get("operation") == "claude-confirm" else msg.get("tool")
            if (not service or name not in self.clients or tool != service.tool
                    or not isinstance(args, dict) or set(cast(dict[str, Any], args)) != {"keyword"}):
                return error("Action refused")
            keyword = cast(dict[str, Any], args).get("keyword")
            if not isinstance(keyword, str) or not keyword.strip() or len(keyword) > 256:
                return error("Supply a keyword of 1 to 256 characters")
            arguments = {"keyword": keyword, "pageSize": 1, "displayMode": 1}
            if self.permissions.check(f"{name}.{service.tool}", arguments).action != "allow":
                return error("Host policy refused the call")
            if "operation" in msg:
                if msg["operation"] != "claude-confirm" or self.confirm is None or self.confirm_lock.locked():
                    return error("No operator approval available")
                async with self.confirm_lock:
                    approved = await self.confirm(keyword)
                    current = read_private_token(self.profile / "grant")
                    return {"approved": approved and hmac.compare_digest(grant.encode(), current.encode())}
            if self.lock.locked():
                return error("Another host search is in progress")
            async with self.lock:
                cooldown = self.profile / "retry-at"
                remaining = math.ceil(float(cooldown.read_text()) - time.time()) if cooldown.exists() else 0
                if remaining > 0:
                    return rate_limit(remaining)
                result = await self.clients[name].call(service.upstream, service.tool, arguments)
                if (delay := retry_seconds(result)) is not None:
                    pending = cooldown.with_suffix(".tmp")
                    pending.write_text(str(time.time() + delay))
                    pending.replace(cooldown)
                    return rate_limit(delay)
                if result.get("isError"):
                    return error("The upstream refused the call")
                # Transport metadata and error details belong to the OAuth owner.
                blocks: list[dict[str, str]] = []
                for raw in result.get("content", []):
                    item = cast(dict[str, Any], raw) if isinstance(raw, dict) else {}
                    if item.get("type") == "text" and isinstance(item.get("text"), str):
                        blocks.append({"type": "text", "text": item["text"]})
                if not blocks and isinstance(result.get("structuredContent"), dict):
                    blocks.append({"type": "text", "text": json.dumps(result["structuredContent"], ensure_ascii=False)})
                if not blocks:
                    return error("No search result payload")
                digest = hashlib.sha256(json.dumps(blocks, sort_keys=True).encode()).hexdigest()
                print(f"host-mcp {service.upstream}.{service.tool} ok sha256={digest}", file=sys.stderr, flush=True)
                return {"content": blocks}
        except (OSError, ValueError, TypeError, OverflowError, RecursionError):
            return error("Host grant or upstream connection unavailable")


@contextlib.asynccontextmanager
async def serving(profile: Path, confirm: Callable[[str], Awaitable[bool]] | None = None) -> AsyncGenerator[None]:
    profile = private_profile(profile)
    registry = json.loads((profile / "registry.json").read_text())
    clients = {k: CodexCredentialProxyClient(Path(v["codex_home"]), profile, v["origin"]) for k, v in registry.items()}
    permissions = AutoModePermissionAdapter(allow_tools=frozenset(f"{k}.{SERVICES[k].tool}" for k in clients))
    broker = HostBroker(profile, clients, permissions, confirm)
    path = profile / "host.sock"
    with (profile / "lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        try:
            async with line_server(str(path), broker.answer):
                yield
        finally:
            path.unlink(missing_ok=True)
            for client in clients.values():
                await client.close()


def _permission_reply(profile: Path, tool: object, raw: object) -> dict[str, Any]:
    decision: dict[str, Any] = {"behavior": "deny", "message": "SCYS search was not approved"}
    if tool == "confirm" and isinstance(raw, dict):
        request = cast(dict[str, Any], raw)
        if request.get("tool_name") == f"mcp__{name_for(profile)}__contentSearch":
            arguments = request.get("input")
            answer = ask(str(profile / "host.sock"), {
                "grant": read_private_token(profile / "grant"), "service": "scys", "confirm_tool": "contentSearch",
                "operation": "claude-confirm", "arguments": arguments,
            })
            if answer.get("approved") is True:
                decision = {"behavior": "allow", "updatedInput": arguments}
    return {"content": [{"type": "text", "text": json.dumps(decision)}]}


def connect(profile: Path, name: str, *, permission_prompt: bool = False) -> None:
    profile = private_profile(profile)
    service = SERVICES[name]
    definition: dict[str, Any] = {
        "name": service.tool, "description": service.description, "annotations": {"readOnlyHint": True},
        "inputSchema": {"type": "object", "properties": {"keyword": {"type": "string"}},
                        "additionalProperties": False, "required": ["keyword"]},
    }
    if permission_prompt:
        definition = {
            "name": "confirm", "description": "Ask the operator about one SCYS search.",
            "inputSchema": {"type": "object", "properties": {"tool_name": {"type": "string"},
                            "input": {"type": "object"}}, "required": ["tool_name", "input"]},
        }
    server_name = name_for(profile) + "_approval" if permission_prompt else name
    def dispatch(tool: object, arguments: object) -> dict[str, Any]:
        if permission_prompt:
            return _permission_reply(profile, tool, arguments)
        return ask(str(profile / "host.sock"), {
            "grant": read_private_token(profile / "grant"), "service": name,
            "tool": tool, "arguments": arguments,
        })

    serve_stdio(server_name, [definition], dispatch)


def serve_stdio(server_name: str, definitions: list[dict[str, Any]],
                dispatch: Callable[[object, object], dict[str, Any]]) -> None:
    for line in sys.stdin.buffer:
        msg = request_of(line)
        if msg is None:
            print(json.dumps({"jsonrpc": "2.0", "id": None, "error": {"code": -32700, "message": "Invalid JSON request"}}), flush=True)
            continue
        if "id" not in msg:
            continue
        method = msg.get("method")
        raw_params = msg.get("params", {})
        params = cast(dict[str, Any], raw_params) if isinstance(raw_params, dict) else None
        reply: dict[str, Any] = {"jsonrpc": "2.0", "id": msg["id"]}
        if params is None:
            reply["error"] = {"code": -32602, "message": "Expected object parameters"}
        elif method == "initialize":
            version = params.get("protocolVersion")
            supported = ("2025-11-25", "2025-06-18", "2025-03-26", "2024-11-05")
            reply["result"] = {"protocolVersion": version if version in supported else supported[0],
                               "capabilities": {"tools": {}}, "serverInfo": {"name": server_name, "version": "1"}}
        elif method == "ping":
            reply["result"] = {}
        elif method == "tools/list":
            reply["result"] = {"tools": definitions}
        elif method == "tools/call":
            try:
                reply["result"] = dispatch(params.get("name"), params.get("arguments"))
            except (OSError, ValueError):
                reply["result"] = error("Host MCP unavailable")
        else:
            reply["error"] = {"code": -32601, "message": "Unknown method"}
        print(json.dumps(reply), flush=True)
