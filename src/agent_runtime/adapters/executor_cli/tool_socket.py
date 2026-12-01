from __future__ import annotations

from connectors.transport import MAX_SOCKET_PATH, line_server, request_of

# The Unix socket line transport now lives in connectors.transport; Hibernaut's own tool sockets share it.
__all__ = ["MAX_SOCKET_PATH", "clip", "line_server", "request_of"]

_MAX_TEXT = 100_000


def clip(text: str) -> str:
    return text if len(text) <= _MAX_TEXT else f"{text[:_MAX_TEXT]}\n[{len(text) - _MAX_TEXT} more characters cut]"
