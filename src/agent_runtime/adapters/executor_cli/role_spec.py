from __future__ import annotations

import json
import re
import tomllib
from collections.abc import Mapping
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Literal, cast

from agent_runtime.adapters.delivery.pr_delivery import DRIVERS, Driver
from agent_runtime.adapters.executor_cli.role_skills import BUILTIN_SKILLS_DIR

ROLE_FILE = "role.toml"
# Every role a deployment gets without declaring it; each is a directory of BUILTIN_SKILLS_DIR.
BUILTIN_ROLES = ("code-reviewer", "sde", "steward")
Checkout = Literal["readonly", "worktree"]
CHECKOUTS: tuple[Checkout, ...] = ("readonly", "worktree")
ROLE_KEYS = frozenset({"description", "instructions", "tools", "denied_tools", "launch_tool", "report", "checkout",
                       "interactive", "delivery", "delivery_instructions"})

# Tools that write files; a read-only role may neither list them nor leave them out of denied_tools by accident.
WRITE_TOOLS = ("Edit", "Write", "MultiEdit", "NotebookEdit")
# The only tools a role declared in [roles] may name. No shell: even git diff and git log write a file given --output.
DATA_ROLE_TOOLS = ("Read", "Grep", "Glob")
# The JSON Schema keywords Hibernaut checks a report against (handoff_mcp.schema_errors); a schema that relies on any
# other one could pass a report Hibernaut cannot check.
_SCHEMA_TYPES = ("object", "array", "string", "boolean")
# enum is held to strings: the check compares with ==, under which 1 is true.
_SCHEMA_KEYS = frozenset({"type", "enum", "required", "properties", "items", "pattern", "if", "then", "description",
                          "title"})
# Fields the transports put beside the report's own and strip before it is checked: the interactive handoff's turn,
# the peer handoff's task and attempt ids (peer_handoff.RESULT_IDS).
RESERVED_FIELDS = ("turn", "task_id", "attempt_id")
_NAME = re.compile(r"[a-z][a-z0-9-]*")


def _no_schema() -> dict[str, Any]:
    return {}


@dataclass(frozen=True, slots=True)
class RoleSpec:
    # A role as data: what an agent of it is told, which tools it may use, the permission tool every launch passes
    # (its tier comes from [projects.<p>.permissions] and its roles.<name> table) and the report it hands back.
    name: str
    description: str = ""
    # SKILL.md files an agent of this role is given unless its own skills replace them.
    instructions: tuple[Path, ...] = ()
    tools: tuple[str, ...] = ()
    denied_tools: tuple[str, ...] = ()
    launch_tool: str = ""
    # JSON schema of the report; Claude Code is held to it and Hibernaut checks it again.
    report: dict[str, Any] = field(default_factory=_no_schema)
    # readonly: the project's main checkout, which the run must leave as it found it; worktree: a task worktree.
    checkout: Checkout = "readonly"
    # Whether an agent of this role runs in a session a person can join unless it says otherwise.
    interactive: bool = False
    # Shipped with Hibernaut; its code-run steps (review, delivery, the Steward toolbox) live in its own executor.
    builtin: bool = False
    # Who calls the delivery tools (open_pr, wait_ci, merge): Hibernaut's code in its fixed order, or the agent itself.
    delivery: Driver = "code"
    # Instructions added for a session that calls the delivery tools itself (driver "agent").
    delivery_instructions: tuple[Path, ...] = ()


def default_launch_tool(role: str) -> str:
    return f"{role.replace('-', '_')}.launch"


def _strings(where: str, raw: Mapping[str, Any], key: str) -> tuple[str, ...]:
    value = raw.get(key, [])
    items = cast(list[object], value) if isinstance(value, list) else None
    if items is None or not all(isinstance(v, str) and v.strip() for v in items):
        raise ValueError(f"{where}.{key} must be a list of non-empty strings")
    return tuple(str(v).strip() for v in items)


def _path(where: str, entry: str, base_dir: Path) -> Path:
    path = Path(entry).expanduser()
    return (path if path.is_absolute() else base_dir / path).resolve()


def _report(where: str, raw: object, base_dir: Path) -> dict[str, Any]:
    if isinstance(raw, str):
        path = _path(where, raw, base_dir)
        try:
            raw = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise ValueError(f"{where}.report: cannot read a JSON schema from {path} ({exc})") from None
    if not isinstance(raw, dict) or cast(dict[str, Any], raw).get("type") != "object":
        raise ValueError(f"{where}.report must be a JSON schema of an object (a file or an inline table)")
    return cast(dict[str, Any], raw)


def _check_schema(where: str, schema: object) -> None:
    if not isinstance(schema, dict):
        raise ValueError(f"{where} must be a JSON schema object")
    node = cast(dict[str, Any], schema)
    unknown = sorted(set(node) - _SCHEMA_KEYS)
    if unknown:
        raise ValueError(f"{where}: {', '.join(unknown)} cannot be checked (supported: {', '.join(sorted(_SCHEMA_KEYS))})")
    if "type" in node and node["type"] not in _SCHEMA_TYPES:
        raise ValueError(f"{where}.type must be one of {', '.join(_SCHEMA_TYPES)}")
    enum = node.get("enum", [])
    if not isinstance(enum, list) or not all(isinstance(v, str) for v in cast(list[object], enum)):
        raise ValueError(f"{where}.enum must be a list of strings")
    if "pattern" in node:
        if not isinstance(node["pattern"], str):
            raise ValueError(f"{where}.pattern must be a string")
        try:
            re.compile(node["pattern"])
        except re.error as exc:
            raise ValueError(f"{where}.pattern is not a regular expression ({exc})") from None
    required = node.get("required", [])
    if not isinstance(required, list) or not all(isinstance(v, str) for v in cast(list[object], required)):
        raise ValueError(f"{where}.required must be a list of strings")
    properties = node.get("properties", {})
    if not isinstance(properties, dict):
        raise ValueError(f"{where}.properties must be a table")
    for key, sub in cast(dict[str, Any], properties).items():
        _check_schema(f"{where}.properties.{key}", sub)
    for key in ("items", "if", "then"):
        if key in node:
            _check_schema(f"{where}.{key}", node[key])


def _fields(node: Mapping[str, Any]) -> set[str]:
    # The report's own field names, including those its if / then branches name.
    named = {*node.get("properties", {}), *node.get("required", [])}
    for key in ("if", "then"):
        if key in node:
            named |= _fields(node[key])
    return named


def parse_report_schema(where: str, raw: object, base_dir: Path, *, check_reserved: bool = True) -> dict[str, Any]:
    report = _report(where, raw, base_dir)
    _check_schema(f"{where}.report", report)
    if check_reserved:
        if taken := [f for f in RESERVED_FIELDS if f in _fields(report)]:
            raise ValueError(f"{where}.report: {', '.join(taken)} is reserved: the handoff sets it beside the report")
    return report


def parse_role_spec(name: str, raw: Mapping[str, Any], *, base_dir: Path, where: str, builtin: bool = False) -> RoleSpec:
    # Relative paths (instructions, report) resolve against base_dir: the role's directory or the deployment file's.
    if not _NAME.fullmatch(name):
        raise ValueError(f"{where}: a role name is lower-case letters, digits and '-', starting with a letter")
    unknown = sorted(set(raw) - ROLE_KEYS)
    if unknown:
        raise ValueError(f"{where}: {', '.join(unknown)} not supported (supported: {', '.join(sorted(ROLE_KEYS))})")
    description = raw.get("description", "")
    if not isinstance(description, str):
        raise ValueError(f"{where}.description must be a string")
    instructions = tuple(_path(where, entry, base_dir) for entry in _strings(where, raw, "instructions"))
    if not instructions:
        raise ValueError(f"{where}.instructions must name at least one SKILL.md file")
    for path in instructions:
        if not path.is_file():
            raise ValueError(f"{where}.instructions: no file at {path}")
    if "report" not in raw:
        raise ValueError(f"{where}.report is required: the JSON schema of what the role hands back")
    checkout = raw.get("checkout", "readonly")
    if checkout not in CHECKOUTS:
        raise ValueError(f"{where}.checkout must be one of {', '.join(CHECKOUTS)}")
    interactive = raw.get("interactive", False)
    if not isinstance(interactive, bool):
        raise ValueError(f"{where}.interactive must be true or false")
    launch_tool = raw.get("launch_tool", default_launch_tool(name))
    if not isinstance(launch_tool, str) or not launch_tool.strip():
        raise ValueError(f"{where}.launch_tool must be a non-empty string")
    tools, denied = _strings(where, raw, "tools"), _strings(where, raw, "denied_tools")
    delivery = raw.get("delivery", "code")
    if delivery not in DRIVERS:
        raise ValueError(f"{where}.delivery must be one of {', '.join(DRIVERS)}")
    delivering = tuple(_path(where, entry, base_dir) for entry in _strings(where, raw, "delivery_instructions"))
    if (delivery != "code" or delivering) and not builtin:
        raise ValueError(f"{where}.delivery: only the built-in sde delivers; a role declared in [roles] hands back a report")
    for path in delivering:
        if not path.is_file():
            raise ValueError(f"{where}.delivery_instructions: no file at {path}")
    if not builtin:
        if checkout != "readonly":
            # Writing needs a task worktree, its lease and a delivery: only the built-in sde has them.
            raise ValueError(f"{where}.checkout: a role declared in [roles] works read-only in the project's checkout")
        if others := [t for t in tools if t not in DATA_ROLE_TOOLS]:
            raise ValueError(f"{where}.tools: {', '.join(others)} can change the checkout of a read-only role; "
                             f"it may name {', '.join(DATA_ROLE_TOOLS)}")
    report = _report(where, raw["report"], base_dir)
    if not builtin:
        _check_schema(f"{where}.report", report)
        if taken := [f for f in RESERVED_FIELDS if f in _fields(report)]:
            raise ValueError(f"{where}.report: {', '.join(taken)} is reserved: the handoff sets it beside the report")
    return RoleSpec(
        name=name, description=description.strip(), instructions=instructions, tools=tools, denied_tools=denied,
        launch_tool=launch_tool.strip(), report=report, checkout=checkout, interactive=interactive, builtin=builtin,
        delivery=delivery, delivery_instructions=delivering,
    )


def _load_builtin(name: str) -> RoleSpec:
    directory = BUILTIN_SKILLS_DIR / name
    with (directory / ROLE_FILE).open("rb") as f:
        raw = tomllib.load(f)
    return parse_role_spec(name, raw, base_dir=directory, where=f"builtin role {name}", builtin=True)


BUILTIN_ROLE_SPECS: dict[str, RoleSpec] = {name: _load_builtin(name) for name in BUILTIN_ROLES}
