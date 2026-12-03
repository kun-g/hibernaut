from __future__ import annotations

import json
import re
import tomllib
from collections.abc import Mapping
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Literal, cast

from agent_runtime.adapters.executor_cli.role_skills import BUILTIN_SKILLS_DIR

ROLE_FILE = "role.toml"
# Every role a deployment gets without declaring it; each is a directory of BUILTIN_SKILLS_DIR.
BUILTIN_ROLES = ("code-reviewer", "sde", "steward")
Checkout = Literal["readonly", "worktree"]
CHECKOUTS: tuple[Checkout, ...] = ("readonly", "worktree")
ROLE_KEYS = frozenset({"description", "instructions", "tools", "denied_tools", "launch_tool", "report", "checkout",
                       "interactive"})
# Tools that write files; a read-only role may neither list them nor leave them out of denied_tools by accident.
WRITE_TOOLS = ("Edit", "Write", "MultiEdit", "NotebookEdit")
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
    if not builtin:
        if checkout != "readonly":
            # Writing needs a task worktree, its lease and a delivery: only the built-in sde has them.
            raise ValueError(f"{where}.checkout: a role declared in [roles] works read-only in the project's checkout")
        if writes := [t for t in tools if t in WRITE_TOOLS or t == "Bash"]:
            raise ValueError(f"{where}.tools: {', '.join(writes)} can change the checkout of a read-only role; "
                             "name read-only commands instead, such as \"Bash(git log:*)\"")
    return RoleSpec(
        name=name, description=description.strip(), instructions=instructions, tools=tools, denied_tools=denied,
        launch_tool=launch_tool.strip(), report=_report(where, raw["report"], base_dir), checkout=checkout,
        interactive=interactive, builtin=builtin,
    )


def _load_builtin(name: str) -> RoleSpec:
    directory = BUILTIN_SKILLS_DIR / name
    with (directory / ROLE_FILE).open("rb") as f:
        raw = tomllib.load(f)
    return parse_role_spec(name, raw, base_dir=directory, where=f"builtin role {name}", builtin=True)


BUILTIN_ROLE_SPECS: dict[str, RoleSpec] = {name: _load_builtin(name) for name in BUILTIN_ROLES}
