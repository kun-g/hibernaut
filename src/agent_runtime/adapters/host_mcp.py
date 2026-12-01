from __future__ import annotations

import contextlib
from collections.abc import AsyncGenerator, Awaitable, Callable
from pathlib import Path
from typing import Any

from agent_runtime.adapters.permissions import AutoModePermissionAdapter
from connectors import host
from connectors.host import (
    SERVICES,
    HostBroker,
    connect,
    name_for,
    private_profile,
    rate_limit,
    register,
    retry_seconds,
    revoke,
)
from connectors.transport import error, serve_stdio

# Hibernaut's wiring of the host connector (connectors.host): its CLI, its registration name and PermissionPort.
__all__ = [
    "ALIAS", "SERVICES", "HostBroker", "approval_entry", "connect", "entry", "error", "name_for", "policy",
    "private_profile", "rate_limit", "register", "retry_seconds", "revoke", "serve", "serve_stdio", "serving",
]

ALIAS = "hb_scys"
LAUNCHER = ("-I", "-m", "agent_runtime.app.main", "host-mcp")


def approval_entry(profile: Path) -> dict[str, Any]:
    return host.approval_entry(profile, LAUNCHER)


def entry(profile: Path, service: str) -> dict[str, Any]:
    return host.entry(profile, service, LAUNCHER)


def policy(tools: frozenset[str]) -> AutoModePermissionAdapter:
    return AutoModePermissionAdapter(allow_tools=tools)


@contextlib.asynccontextmanager
async def serving(profile: Path, confirm: Callable[[str], Awaitable[bool]] | None = None) -> AsyncGenerator[None]:
    async with host.serving(profile, confirm, policy_for=policy):
        yield


async def serve(profile: Path, *, claude_approvals: bool = False) -> None:
    await host.serve(profile, claude_approvals=claude_approvals, policy_for=policy)
