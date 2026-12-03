from __future__ import annotations

import asyncio
import base64
import hashlib
import json
import os
import struct
from collections.abc import Mapping
from typing import Any, cast

# Client half of RFC 6455, enough for one local control socket: masked text frames out, unmasked frames in.
# Not shared with runner/transport/ws_protocol.py: connectors may not import runner (.importlinter).
_GUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"
_TEXT, _CLOSE, _PING, _PONG = 0x1, 0x8, 0x9, 0xA
MAX_MESSAGE_BYTES = 1_048_576


class WSClosed(Exception):
    pass


class WSProtocolError(Exception):
    pass


def _frame(opcode: int, payload: bytes) -> bytes:
    length = len(payload)
    if length < 126:
        header = struct.pack("!BB", 0x80 | opcode, 0x80 | length)
    elif length < 65536:
        header = struct.pack("!BBH", 0x80 | opcode, 0x80 | 126, length)
    else:
        header = struct.pack("!BBQ", 0x80 | opcode, 0x80 | 127, length)
    mask = os.urandom(4)
    return header + mask + bytes(b ^ mask[i & 3] for i, b in enumerate(payload))


async def handshake(reader: asyncio.StreamReader, writer: asyncio.StreamWriter, *, host: str, path: str) -> None:
    key = base64.b64encode(os.urandom(16)).decode("ascii")
    writer.write((f"GET {path} HTTP/1.1\r\nHost: {host}\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n"
                  f"Sec-WebSocket-Key: {key}\r\nSec-WebSocket-Version: 13\r\n\r\n").encode("ascii"))
    await writer.drain()
    try:
        raw = await reader.readuntil(b"\r\n\r\n")
    except asyncio.IncompleteReadError as exc:
        raise WSClosed("closed during the handshake") from exc
    lines = raw.decode("latin-1").split("\r\n")
    if "101" not in lines[0]:
        raise WSProtocolError(f"handshake rejected: {lines[0]}")
    headers = {k.strip().lower(): v.strip() for k, _, v in (line.partition(":") for line in lines[1:]) if v}
    accept = base64.b64encode(hashlib.sha1((key + _GUID).encode("ascii")).digest()).decode("ascii")
    if headers.get("sec-websocket-accept") != accept:
        raise WSProtocolError("invalid Sec-WebSocket-Accept")


async def send_json(writer: asyncio.StreamWriter, obj: Mapping[str, Any]) -> None:
    writer.write(_frame(_TEXT, json.dumps(obj, ensure_ascii=False, separators=(",", ":")).encode("utf-8")))
    await writer.drain()


async def recv_json(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> dict[str, Any]:
    while True:
        try:
            b0, b1 = await reader.readexactly(2)
            length = b1 & 0x7F
            if length == 126:
                length = int(struct.unpack("!H", await reader.readexactly(2))[0])
            elif length == 127:
                length = int(struct.unpack("!Q", await reader.readexactly(8))[0])
            if b1 & 0x80:
                raise WSProtocolError("server frames must not be masked")
            if length > MAX_MESSAGE_BYTES:
                raise WSClosed("message too large")
            payload = await reader.readexactly(length)
        except asyncio.IncompleteReadError as exc:
            raise WSClosed("eof") from exc
        opcode = b0 & 0x0F
        if opcode == _CLOSE:
            raise WSClosed("closed by the server")
        if opcode == _PING:
            writer.write(_frame(_PONG, payload[:125]))
            await writer.drain()
            continue
        if opcode == _PONG:
            continue
        if opcode != _TEXT:
            raise WSProtocolError(f"unexpected opcode {opcode}")
        parsed: object = json.loads(payload.decode("utf-8"))
        if not isinstance(parsed, dict):
            raise WSProtocolError("expected JSON object frame")
        return cast(dict[str, Any], parsed)
