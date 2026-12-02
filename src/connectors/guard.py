from __future__ import annotations

import functools
import re
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from typing import Any, Protocol, cast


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
class Tool:
    # One atomic read-only tool of an external system: an entry of the connector's hard whitelist.
    name: str
    description: str
    input_schema: dict[str, Any]
    # Turns the caller's arguments into the upstream's, or raises ArgumentRefused with the caller's message.
    normalize: Callable[[dict[str, Any]], dict[str, Any]]
    title: str = ""
    read_only: bool = True


@dataclass(frozen=True, slots=True)
class Service:
    title: str
    upstream: str
    origin: str
    tools: Mapping[str, Tool]


# Bounds for values the upstream schema leaves open; a read tool never needs more.
MAX_STRING = 2000
MAX_ITEMS = 50
_INT32 = (-(2**31), 2**31 - 1)
_KEYWORDS = {"type", "description", "pattern", "enum", "minimum", "maximum", "minLength", "maxLength", "items",
             "maxItems", "format"}


@functools.cache
def _pattern(source: str) -> re.Pattern[str]:
    # JSON Schema patterns are ECMA-262: \d is ASCII and a final $ does not match before a trailing newline.
    if source.endswith("$") and not source.endswith("\\$"):
        source = source[:-1] + "\\Z"
    return re.compile(source, re.ASCII)


def _check_schema(schema: dict[str, Any], where: str) -> None:
    # Fail closed at load time: a constraint this validator does not enforce must not be silently ignored.
    unknown = set(schema) - _KEYWORDS
    if unknown or schema.get("type") not in ("string", "integer", "boolean", "array"):
        raise ValueError(f"unsupported schema at {where}: {sorted(unknown) or schema.get('type')}")
    if schema.get("format") not in (None, "int32", "int64"):
        raise ValueError(f"unsupported format at {where}")
    if "pattern" in schema:
        _pattern(schema["pattern"])
    if schema["type"] == "array":
        _check_schema(schema["items"], f"{where}[]")


def _value_ok(schema: dict[str, Any], value: Any) -> bool:
    kind = schema["type"]
    if kind == "boolean":
        return isinstance(value, bool)
    if kind == "integer":
        low, high = _INT32 if schema.get("format") == "int32" else (-(2**63), 2**63 - 1)
        return (isinstance(value, int) and not isinstance(value, bool)
                and max(low, schema.get("minimum", low)) <= value <= min(high, schema.get("maximum", high))
                and ("enum" not in schema or value in schema["enum"]))
    if kind == "string":
        return (isinstance(value, str) and schema.get("minLength", 0) <= len(value)
                <= min(MAX_STRING, schema.get("maxLength", MAX_STRING))
                and ("enum" not in schema or value in schema["enum"])
                and ("pattern" not in schema or _pattern(schema["pattern"]).search(value) is not None))
    items = cast(list[Any], value) if isinstance(value, list) else None
    return (items is not None and len(items) <= min(MAX_ITEMS, schema.get("maxItems", MAX_ITEMS))
            and all(_value_ok(schema["items"], item) for item in items))


def schema_arguments(schema: dict[str, Any]) -> Callable[[dict[str, Any]], dict[str, Any]]:
    # Same contract as a hand-written normalizer: only declared keys, required keys present, every value inside
    # its pinned upstream constraints. Arguments pass through unchanged once accepted.
    properties: dict[str, dict[str, Any]] = schema.get("properties") or {}
    if schema.get("type") != "object":
        raise ValueError("tool schema must be an object")
    for key, sub in properties.items():
        _check_schema(sub, key)
    required = frozenset(schema.get("required") or ())
    if not required <= properties.keys():
        raise ValueError("tool schema requires an undeclared key")

    def normalize(args: dict[str, Any]) -> dict[str, Any]:
        unknown = sorted(set(args) - properties.keys())
        if unknown:
            raise ArgumentRefused(f"Unknown argument: {unknown[0]}")
        missing = sorted(required - args.keys())
        if missing:
            raise ArgumentRefused(f"Missing argument: {missing[0]}")
        for key, value in args.items():
            if not _value_ok(properties[key], value):
                raise ArgumentRefused(f"Argument out of bounds: {key}")
        return dict(args)

    return normalize
