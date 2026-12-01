from __future__ import annotations

import asyncio
import contextlib
import json
import os
import socket
import sys
from collections.abc import AsyncGenerator, Awaitable, Callable
from pathlib import Path
from typing import Any, cast

# Longest Unix socket path every supported system accepts (macOS allows 104 bytes).
MAX_SOCKET_PATH = 100
_STREAM_LIMIT = 4 * 1024 * 1024
_CONNECT_SECONDS = 5.0
_ANSWER_SECONDS = 60.0
MCP_VERSIONS = ("2025-11-25", "2025-06-18", "2025-03-26", "2024-11-05")


def request_of(line: bytes) -> dict[str, Any] | None:
    try:
        request: object = json.loads(line)
    except (ValueError, RecursionError):
        return None
    return cast(dict[str, Any], request) if isinstance(request, dict) else None


def read_secret(path: Path) -> str:
    try:
        mode = path.stat().st_mode
        token = path.read_text(encoding="utf-8").strip()
    except OSError as exc:
        raise ValueError(f"secret file {path} cannot be read ({exc.strerror})") from None
    if mode & 0o077:
        raise ValueError(f"secret file {path} is readable by group or others; run chmod 600 on it")
    if not token:
        raise ValueError(f"secret file {path} is empty")
    return token


@contextlib.asynccontextmanager
async def line_server(path: str, answer: Callable[[bytes], Awaitable[dict[str, Any]]]) -> AsyncGenerator[None]:
    # One JSON line each way, over a Unix socket. A socket left at the path is replaced.
    connections: set[asyncio.Task[None]] = set()

    async def connected(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        task = cast(asyncio.Task[None], asyncio.current_task())
        connections.add(task)
        try:
            while line := await reader.readline():
                writer.write((json.dumps(await answer(line), ensure_ascii=False) + "\n").encode("utf-8"))
                await writer.drain()
        except (ConnectionError, ValueError):
            pass
        finally:
            connections.discard(task)
            writer.close()

    server = await asyncio.start_unix_server(connected, path, limit=_STREAM_LIMIT)
    try:
        yield
    finally:
        server.close()
        for task in list(connections):
            task.cancel()
        await asyncio.gather(*connections, return_exceptions=True)


def ask(path: str, request: dict[str, Any]) -> dict[str, Any]:
    # A directory in /tmp could be another user's, waiting for the token.
    if os.stat(os.path.dirname(path)).st_uid != os.getuid():
        raise PermissionError("its directory belongs to another user")
    with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as connection:
        connection.settimeout(_CONNECT_SECONDS)
        connection.connect(path)
        connection.settimeout(_ANSWER_SECONDS)
        connection.sendall(json.dumps(request).encode("ascii") + b"\n")
        with connection.makefile("rb") as reader:
            line = reader.readline()
    if not line.endswith(b"\n"):
        raise ConnectionError("it closed the connection")
    answer: object = json.loads(line)
    if not isinstance(answer, dict):
        raise ValueError("its answer is malformed")
    return cast(dict[str, Any], answer)


def error(text: str) -> dict[str, Any]:
    return {"isError": True, "content": [{"type": "text", "text": text}]}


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
            reply["result"] = {"protocolVersion": version if version in MCP_VERSIONS else MCP_VERSIONS[0],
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
