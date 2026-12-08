from __future__ import annotations

import asyncio
import contextlib
import fcntl
import functools
import hashlib
import hmac
import json
import math
import os
import re
import secrets
import signal
import stat
import sys
import time
from collections.abc import AsyncGenerator, Awaitable, Callable, Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Protocol, cast
from urllib.parse import urlsplit

from connectors import gmail, scys
from connectors.confirm import confirm_once, open_tty
from connectors.grant import GrantRefused, GrantVerifier, args_sha256
from connectors.guard import Allowlist, ArgumentRefused, Policy, Service, Tool
from connectors.receipt import receipt, to_stderr
from connectors.transport import MAX_SOCKET_PATH, ask, error, line_server, read_secret, request_of, serve_stdio

# The connector's hard whitelist: no policy, grant or caller can reach a service or tool missing here.
SERVICES = {"scys": scys.SERVICE, "gmail": gmail.SERVICE}
ALIAS = "host_scys"
LAUNCHER = ("-I", "-m", "connectors")
_NAME = re.compile(r"[a-zA-Z0-9_-]+")


class Upstream(Protocol):
    async def call(self, server: str, tool: str, arguments: dict[str, Any]) -> dict[str, Any]: ...

    async def close(self) -> None: ...


def private_profile(path: Path) -> Path:
    # The OS uid boundary: only the owner can enter the directory that holds the socket and the profile grant.
    info = path.lstat()
    if not stat.S_ISDIR(info.st_mode) or info.st_uid != os.getuid() or info.st_mode & 0o077:
        raise ValueError("the host MCP profile must be an owner-only directory")
    return path.resolve()


def registered_service(profile: Path) -> str:
    service, = json.loads((private_profile(profile) / "registry.json").read_text())
    if service not in SERVICES:
        raise ValueError("unknown registered service")
    return service


def name_for(profile: Path, service: str = "scys") -> str:
    registry = json.loads((private_profile(profile) / "registry.json").read_text())
    name = registry[service]["name"]
    if not isinstance(name, str) or not _NAME.fullmatch(name):
        raise ValueError("invalid MCP registration name")
    return name


def register(profile: Path, codex_home: Path, name: str, origin: str | None = None, service: str = "scys") -> None:
    spec = SERVICES[service]
    origin = origin or spec.origin
    if not _NAME.fullmatch(name):
        raise ValueError("invalid MCP registration name")
    if len(os.fsencode(profile.resolve() / "host.sock")) > MAX_SOCKET_PATH:
        raise ValueError("use a shorter host MCP profile path")
    config = {"name": name, "origin": origin}
    if service == "scys":
        if not codex_home.is_absolute():
            raise ValueError("specify an absolute Codex home")
        config["codex_home"] = str(codex_home.resolve())
    url = urlsplit(origin)
    if service == "gmail" and origin != spec.origin:
        raise ValueError("use the Gmail origin")
    if origin != spec.origin and not (url.scheme == "http" and url.hostname == "127.0.0.1"
            and url.port and origin == f"http://127.0.0.1:{url.port}"):
        raise ValueError(f"use the {spec.title} origin or a loopback fixture origin")
    profile.mkdir(mode=0o700)
    (profile / ".gitignore").write_text("*\n")
    (profile / "registry.json").write_text(json.dumps({service: config}))
    with os.fdopen(
        os.open(profile / "grant", os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600), "w"
    ) as grant:
        grant.write(secrets.token_urlsafe(32))


def revoke(profile: Path) -> None:
    (private_profile(profile) / "grant").unlink(missing_ok=True)


def approval_entry(profile: Path, launcher: tuple[str, ...] = LAUNCHER) -> dict[str, Any]:
    return {"command": sys.executable, "args": [*launcher, "claude-permission", str(private_profile(profile))]}


def entry(profile: Path, service: str, launcher: tuple[str, ...] = LAUNCHER) -> dict[str, Any]:
    return {"command": sys.executable, "args": [*launcher, "connect", str(private_profile(profile)), service]}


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


@dataclass
class _Trail:
    operation: str = "call"
    service_id: str | None = None
    tool_name: str | None = None
    args_sha256: str | None = None
    outcome: str = "unavailable"
    reason: str | None = None
    result_sha256: str | None = None
    grant_nonce: str | None = None

    def refuse(self, reason: str, text: str) -> dict[str, Any]:
        self.outcome, self.reason = "refused", reason
        return error(text)


class HostBroker:
    # The connector's policy enforcement point. It owns no business context: the caller's decision point (a
    # PermissionPort, or an Allowlist when run alone) decides, an optional signed call grant proves that decision,
    # and the hard whitelist above bounds both.
    def __init__(self, profile: Path, clients: Mapping[str, Upstream], permissions: Policy,
                 confirm: Callable[[str], Awaitable[bool]] | None = None, *, grants: GrantVerifier | None = None,
                 audit: Callable[[dict[str, Any]], None] = to_stderr):
        self.profile = profile
        self.clients = clients
        self.permissions = permissions
        self.lock = asyncio.Lock()
        self.confirm_lock = asyncio.Lock()
        self.confirm = confirm
        self.grants = grants
        self.audit = audit

    async def answer(self, line: bytes) -> dict[str, Any]:
        started = time.monotonic()
        trail = _Trail()
        reply = await self._answer(request_of(line) or {}, trail)
        with contextlib.suppress(OSError, ValueError):
            self.audit(receipt(connector="host", started=started, **vars(trail)))
        return reply

    async def _answer(self, msg: dict[str, Any], trail: _Trail) -> dict[str, Any]:
        try:
            grant = read_secret(self.profile / "grant")
            supplied = msg.get("grant")
            if not isinstance(supplied, str) or not hmac.compare_digest(grant.encode(), supplied.encode()):
                return trail.refuse("profile_grant", "Host grant refused")
            name = msg.get("service")
            service: Service | None = SERVICES.get(name) if isinstance(name, str) else None
            args = msg.get("arguments")
            confirming = msg.get("operation") == "claude-confirm"
            tool = msg.get("confirm_tool") if confirming else msg.get("tool")
            spec: Tool | None = service.tools.get(tool) if service and isinstance(tool, str) else None
            trail.operation = "confirm" if confirming else "call"
            trail.service_id = name if isinstance(name, str) else None
            trail.tool_name = tool if isinstance(tool, str) else None
            if isinstance(args, dict):
                with contextlib.suppress(TypeError, ValueError, RecursionError):
                    trail.args_sha256 = args_sha256(cast(dict[str, Any], args))
            if (not service or not spec or not isinstance(name, str) or name not in self.clients
                    or not isinstance(args, dict)):
                return trail.refuse("whitelist", "Action refused")
            caller = cast(dict[str, Any], args)
            try:
                arguments = spec.normalize(caller)
            except ArgumentRefused as exc:
                return trail.refuse("arguments", str(exc))
            if self.grants is not None and not confirming:
                try:
                    claims = self.grants.verify(msg.get("call_grant"), name, spec.name, caller)
                except GrantRefused as exc:
                    return trail.refuse(f"call_grant_{exc.reason}", "Call grant refused")
                trail.grant_nonce = claims.nonce
            if self.permissions.check(f"{name}.{spec.name}", arguments).action != "allow":
                return trail.refuse("policy", "Host policy refused the call")
            if "operation" in msg:
                if not confirming or self.confirm is None or self.confirm_lock.locked():
                    return trail.refuse("no_operator", "No operator approval available")
                async with self.confirm_lock:
                    approved = await self.confirm(f"{spec.name} {json.dumps(caller, ensure_ascii=False, sort_keys=True)}")
                    current = read_secret(self.profile / "grant")
                    approved = approved and hmac.compare_digest(grant.encode(), current.encode())
                    trail.outcome = "approved" if approved else "denied"
                    return {"approved": approved}
            if self.lock.locked():
                return trail.refuse("busy", "Another host call is in progress")
            async with self.lock:
                cooldown = self.profile / "retry-at"
                remaining = math.ceil(float(cooldown.read_text()) - time.time()) if cooldown.exists() else 0
                if remaining > 0:
                    trail.outcome = "rate_limited"
                    return rate_limit(remaining)
                try:
                    result = await self.clients[name].call(service.upstream, spec.name, arguments)
                except gmail.SenderRefused:
                    return trail.refuse("whitelist", "Gmail sender domain refused")
                if (delay := retry_seconds(result)) is not None:
                    pending = cooldown.with_suffix(".tmp")
                    pending.write_text(str(time.time() + delay))
                    pending.replace(cooldown)
                    trail.outcome = "rate_limited"
                    return rate_limit(delay)
                trail.outcome = "upstream_error"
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
                    trail.reason = "empty"
                    return error("No result payload")
                trail.outcome = "ok"
                trail.result_sha256 = hashlib.sha256(json.dumps(blocks, sort_keys=True).encode()).hexdigest()
                return {"content": blocks}
        except (OSError, ValueError, TypeError, OverflowError, RecursionError):
            trail.outcome = "unavailable"
            return error("Host grant or upstream connection unavailable")


@contextlib.asynccontextmanager
async def serving(profile: Path, confirm: Callable[[str], Awaitable[bool]] | None = None, *,
                  policy_for: Callable[[frozenset[str]], Policy] = Allowlist,
                  grants: GrantVerifier | None = None) -> AsyncGenerator[None]:
    profile = private_profile(profile)
    registry = json.loads((profile / "registry.json").read_text())
    clients: dict[str, Upstream] = {}
    for service, config in registry.items():
        if service == "gmail":
            clients[service] = gmail.GmailClient(gmail.GmailAPI().get)
        elif service == "scys":
            clients[service] = scys.CodexCredentialProxyClient(Path(config["codex_home"]), profile, config["origin"])
        else:
            raise ValueError("unknown registered service")
    broker = HostBroker(profile, clients, policy_for(frozenset(f"{k}.{t}" for k in clients for t in SERVICES[k].tools)), confirm,
                        grants=grants)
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


async def serve(profile: Path, *, claude_approvals: bool = False,
                policy_for: Callable[[frozenset[str]], Policy] = Allowlist) -> None:
    stopped = asyncio.Event()
    loop = asyncio.get_running_loop()
    loop.add_signal_handler(signal.SIGTERM, stopped.set)
    with contextlib.ExitStack() as stack:
        confirm = None
        if claude_approvals:
            tty = stack.enter_context(open("/dev/tty", "w", encoding="utf-8", opener=open_tty))
            if os.tcgetpgrp(tty.fileno()) != os.getpgrp():
                raise ValueError("start the approval console in its own foreground terminal")
            confirm = functools.partial(confirm_once, tty, SERVICES[registered_service(profile)].title)
        async with serving(profile, confirm, policy_for=policy_for):
            await stopped.wait()


def _permission_reply(profile: Path, name: str, tool: object, raw: object) -> dict[str, Any]:
    service = SERVICES[name]
    decision: dict[str, Any] = {"behavior": "deny", "message": f"{service.title} call was not approved"}
    if tool == "confirm" and isinstance(raw, dict):
        request = cast(dict[str, Any], raw)
        prefix = f"mcp__{name_for(profile, name)}__"
        requested = request.get("tool_name")
        if isinstance(requested, str) and requested.startswith(prefix) and requested[len(prefix):] in service.tools:
            arguments = request.get("input")
            answer = ask(str(profile / "host.sock"), {
                "grant": read_secret(profile / "grant"), "service": name, "confirm_tool": requested[len(prefix):],
                "operation": "claude-confirm", "arguments": arguments,
            })
            if answer.get("approved") is True:
                decision = {"behavior": "allow", "updatedInput": arguments}
    return {"content": [{"type": "text", "text": json.dumps(decision)}]}


def connect(profile: Path, name: str, *, permission_prompt: bool = False) -> None:
    profile = private_profile(profile)
    service = SERVICES[name]
    definitions: list[dict[str, Any]] = [{
        "name": t.name, **({"title": t.title} if t.title else {}), "description": t.description,
        "annotations": {"readOnlyHint": t.read_only}, "inputSchema": t.input_schema,
    } for t in service.tools.values()]
    if permission_prompt:
        definitions = [{
            "name": "confirm", "description": f"Ask the operator about one {service.title} call.",
            "inputSchema": {"type": "object", "properties": {"tool_name": {"type": "string"},
                            "input": {"type": "object"}}, "required": ["tool_name", "input"]},
        }]
    server_name = name_for(profile, name) + "_approval" if permission_prompt else name

    def dispatch(tool: object, arguments: object) -> dict[str, Any]:
        if permission_prompt:
            return _permission_reply(profile, name, tool, arguments)
        return ask(str(profile / "host.sock"), {
            "grant": read_secret(profile / "grant"), "service": name,
            "tool": tool, "arguments": arguments,
        })

    serve_stdio(server_name, definitions, dispatch)
