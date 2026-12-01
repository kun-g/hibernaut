from __future__ import annotations

import hashlib
from typing import Any

from tests.support.switchboard_support import StaticCredentials

# Test-only placeholders; not real credentials.
RELAY_HB = "test-relay-hibernaut-linux"
RELAY_TB = "test-relay-taskboard"
MCP_HB = "test-mcp-hibernaut-linux"
MCP_TB = "test-mcp-taskboard"


def digest(token: str) -> str:
    return "sha256:" + hashlib.sha256(token.encode("utf-8")).hexdigest()


# hibernaut and taskboard each have their own token on both channels.
def both_consumers() -> dict[str, Any]:
    return {
        "relay": {"hibernaut": digest(RELAY_HB), "taskboard": [digest(RELAY_TB)]},
        "mcp": {"hibernaut": digest(MCP_HB), "taskboard": digest(MCP_TB)},
    }


# Mid-migration: only hibernaut has its own tokens, taskboard still uses the shared pair.
def hibernaut_only() -> dict[str, Any]:
    return {"relay": {"hibernaut": digest(RELAY_HB)}, "mcp": {"hibernaut": digest(MCP_HB)}}


def without_shared() -> StaticCredentials:
    credentials = StaticCredentials()
    del credentials.secrets["relay"], credentials.secrets["mcp"]
    return credentials
