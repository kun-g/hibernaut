from __future__ import annotations

import asyncio
import contextlib
import json
import os
import stat
from collections.abc import AsyncGenerator
from pathlib import Path
from typing import Any, cast
from urllib.parse import urlsplit

from connectors import websocket as ws
from connectors.guard import ArgumentRefused, Service, Tool, schema_arguments


def _search_arguments(args: dict[str, Any]) -> dict[str, Any]:
    if set(args) != {"keyword"}:
        raise ArgumentRefused("Action refused")
    keyword = args["keyword"]
    if not isinstance(keyword, str) or not keyword.strip() or len(keyword) > 256:
        raise ArgumentRefused("Supply a keyword of 1 to 256 characters")
    return {"keyword": keyword, "pageSize": 1, "displayMode": 1}


def _pinned_tools() -> dict[str, Tool]:
    # scys_tools.json pins the upstream tools/list entries of every read-only tool, so a tool added or widened
    # upstream stays unreachable until it is classified and pinned here.
    pinned = json.loads((Path(__file__).parent / "scys_tools.json").read_text(encoding="utf-8"))
    tools: dict[str, dict[str, Any]] = pinned["tools"]
    if set(tools) & WRITES.keys() or {*tools, *WRITES, SEARCH.name} != set(pinned["upstream_tools"]):
        raise ValueError("every pinned upstream tool must be classified exactly once")
    return {name: Tool(name=name, title=spec["title"], description=spec["description"], input_schema=spec["inputSchema"],
                       normalize=schema_arguments(spec["inputSchema"])) for name, spec in tools.items()}


# Tools that change state on SCYS or consume the account's quota, kept off the whitelist. A tool is read-only
# only if its upstream description says it reads; when in doubt it is listed here.
WRITES = {
    "addCoinToTopic": "spends the account's daily anchor coins on a post",
    "addFavorite": "adds a post to the account's favorites",
    "topicLike": "likes a post",
    "tokenrank__setFollowStatus": "follows or unfollows a user",
    "updateMySetting": "changes the account's settings",
    "co-creation__submitFeedback": "publishes product feedback",
    "co-creation__supplementFeedback": "publishes a comment on feedback",
    "skillhubCreateComment": "publishes a Skill comment or co-creation version",
    "skillhubManageMySkill": "submits, withdraws, unlists or edits the account's Skill",
    "skillhubPublish": "previews and submits a Skill release",
    "skillhubPublishUploadUrl": "issues an upload credential for a Skill package",
    "skillhubReadmeImageUploadUrl": "issues an upload credential for README images",
    "skillhubReplyOfficialFeedback": "publishes a reply to official feedback",
    "skillhubReportInstalled": "updates the server-side install record",
    "skillhubReportRunEvent": "reports Skill run events",
    "skillhubUpdateReadme": "overwrites a Skill README",
    "startAiYiRenChat": "creates a question record and spends model quota",
    "startLiuXiaoPaiChat": "creates a question record and spends model quota",
    "startShengcaiAiChat": "creates a question record and spends model quota",
    # Unclear: step one of a write workflow whose dynamic data may be recorded server-side.
    "skillhubCreateGuide": "starts the Skill publishing workflow (unclear, treated as a write)",
    "skillhubInstallGuide": "starts the Skill install workflow and records targets for audit (unclear, treated as a write)",
}

# contentSearch keeps its original narrow contract: one keyword, one compact result.
SEARCH = Tool(
    name="contentSearch", description="Search SCYS by keyword and return one result.",
    input_schema={"type": "object", "properties": {"keyword": {"type": "string"}},
                  "additionalProperties": False, "required": ["keyword"]},
    normalize=_search_arguments,
)

SERVICE = Service(title="SCYS", upstream="scys-mcp", origin="https://mcp.scys.com",
                  tools={SEARCH.name: SEARCH, **_pinned_tools()})


class ControlConnection:
    def __init__(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter):
        self.reader = reader
        self.writer = writer
        self.rid = 0

    async def request(self, method: str, params: dict[str, Any]) -> dict[str, Any]:
        self.rid += 1
        await ws.send_json(self.writer, {"id": self.rid, "method": method, "params": params})
        while True:
            msg = await ws.recv_json(self.reader, self.writer)
            if "method" in msg:
                if "id" in msg:
                    raise ValueError("operator action required")
                continue
            if msg.get("id") == self.rid:
                if "error" in msg:
                    return {"isError": True, "error": msg["error"]}
                if isinstance(msg.get("result"), dict):
                    return cast(dict[str, Any], msg["result"])
                raise ValueError("unexpected Codex proxy reply")


@contextlib.asynccontextmanager
async def control_connection(socket: Path) -> AsyncGenerator[ControlConnection]:
    # The Codex rendezvous may be a symlink to an owner-only Unix socket.
    path = socket.resolve(strict=True)
    for endpoint in (path, path.parent, socket.parent):
        info = endpoint.stat()
        if info.st_uid != os.getuid() or info.st_mode & 0o022:
            raise ValueError("untrusted Codex control socket")
    if not stat.S_ISSOCK(path.stat().st_mode):
        raise ValueError("expected a Codex control socket")
    reader, writer = await asyncio.open_unix_connection(path)
    try:
        await ws.handshake(reader, writer, host="localhost", path="/")
        connection = ControlConnection(reader, writer)
        init = await connection.request("initialize", {
            "clientInfo": {"name": "hibernaut", "version": "1"}, "capabilities": {"experimentalApi": True},
        })
        if init.get("isError"):
            raise ValueError("Codex refused initialization")
        await ws.send_json(writer, {"method": "initialized"})
        yield connection
    except (ws.WSProtocolError, ws.WSClosed, EOFError) as exc:
        raise ConnectionError("Codex control connection unavailable") from exc
    finally:
        writer.close()
        await writer.wait_closed()


class _StaleConnection(Exception):
    pass


class CodexCredentialProxyClient:
    # The one running daemon owns OAuth. One lazy, ephemeral thread serves this broker until
    # disconnect. Losing a response never replays a call that may already have reached SCYS.
    def __init__(self, codex_home: Path, workdir: Path, origin: str) -> None:
        self.socket = codex_home / "app-server-control/app-server-control.sock"
        self.workdir = workdir
        self.origin = origin
        self.stack = contextlib.AsyncExitStack()
        self.connection: ControlConnection | None = None
        self.thread_id = ""

    async def close(self) -> None:
        try:
            if self.connection and self.thread_id:
                async with asyncio.timeout(2):
                    await self.connection.request("thread/unsubscribe", {"threadId": self.thread_id})
        except (OSError, EOFError, ValueError, ws.WSProtocolError, ws.WSClosed):
            pass
        finally:
            self.connection = None
            self.thread_id = ""
            await self.stack.aclose()

    async def call(self, server: str, tool: str, arguments: dict[str, Any]) -> dict[str, Any]:
        try:
            async with asyncio.timeout(45):
                try:
                    return await self._call(server, tool, arguments)
                except _StaleConnection:
                    # The daemon restarts itself to update, which kills the cached connection. Nothing reached
                    # SCYS yet, so one fresh connection is safe.
                    await self.close()
                    return await self._call(server, tool, arguments)
        except (OSError, EOFError, ValueError, ws.WSProtocolError, ws.WSClosed) as exc:
            await self.close()
            raise ConnectionError("the Codex owner is unavailable") from exc

    async def _call(self, server: str, tool: str, arguments: dict[str, Any]) -> dict[str, Any]:
        reused = self.connection is not None
        try:
            if self.connection is None:
                self.connection = await self.stack.enter_async_context(control_connection(self.socket))
            # config/read is the owner's public configuration API. Never open an OAuth store
            # or pass transport settings, headers or other services' configuration to a client.
            effective = await self.connection.request("config/read", {"cwd": str(self.workdir), "includeLayers": False})
            config = effective.get("config", {})
            servers: dict[str, Any] = config.get("mcp_servers") or {}
            settings = servers.get(server)
            if not isinstance(settings, dict):
                raise ValueError("MCP service is not configured in the owner")
            scope = cast(dict[str, Any], settings)
            url = urlsplit(scope.get("url") or "")
            if not url.netloc or f"{url.scheme}://{url.netloc}" != self.origin:
                return {"isError": True}
            tools: dict[str, Any] = scope.get("tools") or {}
            mode = tools.get(tool, {}).get("approval_mode") or scope.get("default_tools_approval_mode")
            if (scope.get("enabled") is False or mode == "prompt"
                    or tool in (scope.get("disabled_tools") or [])
                    or (scope.get("enabled_tools") is not None and tool not in scope["enabled_tools"])):
                return {"isError": True}
            if not self.thread_id:
                overrides = {f"mcp_servers.{k}.enabled": False for k in servers if k != server}
                plugins: dict[str, Any] = config.get("plugins") or {}
                overrides.update({f"plugins.{k}.enabled": False for k in plugins})
                overrides["features.apps"] = False
                started = await self.connection.request("thread/start", {
                    "cwd": str(self.workdir), "ephemeral": True, "sandbox": "read-only",
                    "config": overrides, "selectedCapabilityRoots": [],
                })
                if not isinstance(started.get("thread", {}).get("id"), str):
                    raise ConnectionError("Codex refused the read-only thread")
                self.thread_id = started["thread"]["id"]
            inventory = await self.connection.request("mcpServerStatus/list", {
                "threadId": self.thread_id, "serverName": server, "detail": "toolsAndAuthOnly",
            })
        except (OSError, EOFError, ws.WSProtocolError, ws.WSClosed) as exc:
            if reused:
                raise _StaleConnection from exc
            raise
        registrations = inventory.get("data", [])
        if len(registrations) != 1:
            return {"isError": True}
        found = registrations[0]
        if (found.get("name") != server or found.get("httpOrigin") != self.origin
                or tool not in found.get("tools", {})
                or (self.origin.startswith("https:") and found.get("authStatus") != "oAuth")):
            return {"isError": True}
        return await self.connection.request("mcpServer/tool/call", {
            "threadId": self.thread_id, "server": server, "environmentId": found.get("environmentId"),
            "tool": tool, "arguments": arguments,
        })
