from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from typing import Any, Protocol


class Verdict(Protocol):
    @property
    def action(self) -> str: ...


class Policy(Protocol):
    # Structurally a PermissionPort: a control plane hands its own decision point in, a standalone host an Allowlist.
    def check(self, tool_name: str, args: dict[str, Any]) -> Verdict: ...


@dataclass(frozen=True, slots=True)
class Decision:
    action: str
    reason: str = ""


@dataclass(frozen=True, slots=True)
class Allowlist:
    tools: frozenset[str]

    def check(self, tool_name: str, args: dict[str, Any]) -> Decision:
        if tool_name in self.tools:
            return Decision("allow")
        return Decision("block", f"{tool_name} is not on the connector allowlist")


class ArgumentRefused(Exception):
    pass


@dataclass(frozen=True, slots=True)
class Service:
    # One atomic tool of one external system: the connector's hard whitelist entry.
    title: str
    upstream: str
    tool: str
    description: str
    origin: str
    input_schema: dict[str, Any]
    # Turns the caller's arguments into the upstream's, or raises ArgumentRefused with the caller's message.
    normalize: Callable[[dict[str, Any]], dict[str, Any]]
    # What an operator is asked to approve.
    subject: Callable[[dict[str, Any]], str]
    read_only: bool = True
