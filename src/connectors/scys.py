from __future__ import annotations

import asyncio
import contextlib
import os
import stat
from collections.abc import AsyncGenerator
from pathlib import Path
from typing import Any, cast
from urllib.parse import urlsplit

from connectors import websocket as ws
from connectors.guard import ArgumentRefused, Service


def _search_arguments(args: dict[str, Any]) -> dict[str, Any]:
    if set(args) != {"keyword"}:
        raise ArgumentRefused("Action refused")
    keyword = args["keyword"]
    if not isinstance(keyword, str) or not keyword.strip() or len(keyword) > 256:
        raise ArgumentRefused("Supply a keyword of 1 to 256 characters")
    return {"keyword": keyword, "pageSize": 1, "displayMode": 1}


SERVICE = Service(
    title="SCYS", upstream="scys-mcp", tool="contentSearch",
    description="Search SCYS by keyword and return one result.", origin="https://mcp.scys.com",
    input_schema={"type": "object", "properties": {"keyword": {"type": "string"}},
                  "additionalProperties": False, "required": ["keyword"]},
    normalize=_search_arguments, subject=lambda args: str(args["keyword"]),
)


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
        except (OSError, EOFError, ValueError, ws.WSProtocolError, ws.WSClosed) as exc:
            await self.close()
            raise ConnectionError("the Codex owner is unavailable") from exc
