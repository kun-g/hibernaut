#!/usr/bin/env python3
# Stdio MCP server the launcher gives an SDE session whose project lets the developer deliver (delivery driver
# "agent"). It holds no state and no credentials: each call opens the runtime's socket for this session anew, and the
# runtime answers only while it runs a delivery turn of the session, checking the token and every gate. Started as
# `python -I <this file> <socket> <token>`; stdlib only, like memory_mcp.py, because the session outlives the runtime
# process that started it.
from __future__ import annotations

import json
import os
import socket
import sys
from collections.abc import Iterable
from typing import Any, cast

SERVER_NAME = "hibernaut_delivery"
TOOL_NAMES = ("open_pr", "wait_ci", "merge")
_DEFAULT_PROTOCOL = "2025-06-18"
_CONNECT_SECONDS = 5.0
_NO_ARGUMENTS: dict[str, Any] = {"type": "object", "properties": {}, "additionalProperties": False}


def tool_definitions() -> list[dict[str, Any]]:
    return [
        {"name": "open_pr",
         "description": "Merge the latest base into this branch, set the version, run the repository checks, push the "
                        "branch and open (or update) its pull request, then confirm GitHub shows the pushed head. "
                        "Refused while the branch has changes the independent review has not passed.",
         "inputSchema": _NO_ARGUMENTS},
        {"name": "wait_ci",
         "description": "Check the merge gates, then wait for CI on the pull request's current head. Answers passed, "
                        "stale (call open_pr again), a failure with its log, or waiting: then end your turn, "
                        "Hibernaut wakes you when GitHub reports.",
         "inputSchema": _NO_ARGUMENTS},
        {"name": "merge",
         "description": "Merge the pull request at its current head. Only after a passed review, CI passed on this "
                        "very head and the permission table's tier; answers merged, held (with the gate), or moved "
                        "(call open_pr and wait_ci again).",
         "inputSchema": _NO_ARGUMENTS},
    ]


def ask(path: str, request: dict[str, Any]) -> dict[str, Any]:
    # A directory in /tmp could be another user's, waiting for the token.
    if os.stat(os.path.dirname(path)).st_uid != os.getuid():
        raise PermissionError("its directory belongs to another user")
    with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as connection:
        connection.settimeout(_CONNECT_SECONDS)
        connection.connect(path)
        # open_pr runs the repository checks: the answer takes as long as they do.
        connection.settimeout(None)
        connection.sendall(json.dumps(request).encode("ascii") + b"\n")
        with connection.makefile("rb") as reader:
            line = reader.readline()
    if not line.endswith(b"\n"):
        raise ConnectionError("it closed the connection")
    answer: object = json.loads(line)
    if not isinstance(answer, dict):
        raise ValueError("its answer is malformed")
    return cast(dict[str, Any], answer)


def call(path: str, token: str, params: dict[str, Any]) -> dict[str, Any]:
    try:
        answer = ask(path, {"token": token, "name": params.get("name")})
    except (OSError, ValueError) as exc:
        answer = {
            "text": f"Hibernaut is not delivering this task right now ({exc}). The delivery tools work only in a "
                    "delivery turn, after the review passed; report as your contract says.",
            "error": True,
        }
    result: dict[str, Any] = {"content": [{"type": "text", "text": str(answer.get("text", ""))}]}
    if answer.get("error"):
        result["isError"] = True
    return result


def handle(path: str, token: str, request: dict[str, Any]) -> dict[str, Any] | None:
    method, rid, given = request.get("method"), request.get("id"), request.get("params")
    if rid is None:
        return None
    params = cast(dict[str, Any], given) if isinstance(given, dict) else {}
    result: dict[str, Any]
    if method == "initialize":
        result = {
            "protocolVersion": params.get("protocolVersion") or _DEFAULT_PROTOCOL,
            "capabilities": {"tools": {}},
            "serverInfo": {"name": SERVER_NAME, "version": "1"},
        }
    elif method == "ping":
        result = {}
    elif method == "tools/list":
        result = {"tools": tool_definitions()}
    elif method == "tools/call":
        result = call(path, token, params)
    else:
        return {"jsonrpc": "2.0", "id": rid, "error": {"code": -32601, "message": f"unknown method {method}"}}
    return {"jsonrpc": "2.0", "id": rid, "result": result}


def serve(path: str, token: str, lines: Iterable[bytes]) -> None:
    for line in lines:
        try:
            request: object = json.loads(line)
        except (ValueError, RecursionError):
            continue
        if isinstance(request, dict):
            reply = handle(path, token, cast(dict[str, Any], request))
            if reply is not None:
                sys.stdout.write(json.dumps(reply) + "\n")
                sys.stdout.flush()


def main(path: str, token: str) -> int:
    serve(path, token, sys.stdin.buffer)
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1], sys.argv[2]))
