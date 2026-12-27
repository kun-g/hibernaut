from __future__ import annotations

import tomllib
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Literal, cast

from agent_runtime.adapters.executor_cli.claude_code import (
    EFFORTS,
    ClaudeCodeLauncher,
    ClaudeCodeProfile,
    looks_like_real_secret,
    parse_profile,
)
from agent_runtime.adapters.executor_cli.role_skills import SKILL_FILE
from agent_runtime.adapters.executor_cli.role_spec import parse_report_schema
from agent_runtime.adapters.executor_cli.toolsets import (
    ToolsetDefinition,
    resolve_toolsets,
    validate_toolset_workspaces,
)

SOUL_FILE = "SOUL.md"
AGENT_FILE = "agent.toml"
Workspace = Literal["none", "readonly", "worktree"]
WORKSPACES: tuple[Workspace, ...] = ("none", "readonly", "worktree")

DIRECTORY_KEYS = frozenset({
    "description", "model", "effort", "workspace", "workdir", "toolsets", "report", "interactive", "skills", "env",
})
INLINE_AGENT_KEYS = DIRECTORY_KEYS | frozenset({
    "from", "inbox", "instructions", "executor", "max_concurrency",
})


def _workspace(raw: object, where: str) -> Workspace:
    if raw not in WORKSPACES:
        raise ValueError(f"{where}.workspace must be one of {', '.join(WORKSPACES)}, got {raw!r}")
    return raw


def _string_list(where: str, key: str, raw: object) -> tuple[str, ...]:
    if not isinstance(raw, list) or not all(isinstance(v, str) and v.strip() for v in cast(list[object], raw)):
        raise ValueError(f"{where}.{key} must be a list of non-empty strings")
    return tuple(str(v).strip() for v in cast(list[str], raw))


def _resolve_bound(base: Path, raw: str, where: str, boundary: Path | None = None) -> Path:
    path = Path(raw).expanduser()
    if path.is_absolute():
        return path.resolve()
    root = base.resolve()
    allowed = (boundary or base).resolve()
    resolved = (root / path).resolve()
    if not resolved.is_relative_to(allowed):
        raise ValueError(f"{where}: path {raw!r} escapes the allowed directory {allowed}")
    return resolved


def _resolve_skill(base: Path, raw: str, where: str, boundary: Path | None = None) -> Path:
    path = _resolve_bound(base, raw, where, boundary)
    if path.is_dir():
        path = path / SKILL_FILE
    if not path.is_file():
        raise ValueError(f"{where}: skill '{raw}' not found (no file at {path})")
    return path


@dataclass(frozen=True, slots=True)
class DeclarativeSource:
    agent_id: str
    directory: Path | None
    inline: Mapping[str, Any]
    instructions_raw: object
    config_dir: Path
    launchers: Mapping[str, ClaudeCodeLauncher]
    credential_proxy_url: str
    executor_base: Mapping[str, Any]
    executor_name: str


@dataclass(frozen=True, slots=True)
class LoadedDeclarative:
    agent_id: str
    description: str
    profile: ClaudeCodeProfile
    workspace: Workspace
    workdir: str
    toolsets: tuple[ToolsetDefinition, ...]
    toolset_names: tuple[str, ...]
    report: dict[str, Any] | None
    instructions_text: str
    interactive: bool
    skills: tuple[Path, ...]
    directory: Path | None
    executor_name: str


def _reject_secrets(where: str, raw: object, key_path: str = "") -> None:
    if isinstance(raw, str):
        if looks_like_real_secret(raw):
            field = f"{where}.{key_path}" if key_path else where
            raise ValueError(
                f"{field} looks like a real credential (a known key prefix); real keys stay in the gateway or "
                "credential proxy"
            )
    elif isinstance(raw, Mapping):
        for key, value in cast(Mapping[object, object], raw).items():
            _reject_secrets(where, value, f"{key_path}.{key}" if key_path else str(key))
    elif isinstance(raw, list):
        for index, value in enumerate(cast(list[object], raw)):
            _reject_secrets(where, value, f"{key_path}[{index}]")


def _load_directory(directory: Path, agent_id: str) -> dict[str, Any]:
    where = f"agents.{agent_id}"
    if not directory.exists() or not directory.is_dir():
        raise ValueError(f"{where}.from: agent directory {directory} does not exist or is not a directory")
    path = directory / AGENT_FILE
    if not path.exists():
        return {}
    try:
        with path.open("rb") as f:
            parsed = tomllib.load(f)
    except (OSError, tomllib.TOMLDecodeError) as exc:
        raise ValueError(f"{where}: cannot read {AGENT_FILE} in {directory} ({exc})") from None
    data = parsed
    unknown = sorted(set(data) - DIRECTORY_KEYS)
    if unknown:
        raise ValueError(f"{where}: {AGENT_FILE} has unknown keys: {', '.join(unknown)}")
    _reject_secrets(where, data)
    return data


def _instruction_parts(where: str, raw: object, base: Path, *, allow_text: bool,
                       boundary: Path | None = None) -> list[tuple[Path | None, str]]:
    if raw is None:
        return []
    entries = list(cast(list[object], raw)) if isinstance(raw, list) else [raw]
    parts: list[tuple[Path | None, str]] = []
    for entry in entries:
        if not isinstance(entry, str) or not entry.strip():
            raise ValueError(f"{where} must be a non-empty string or a list of them")
        raw_entry = entry.strip()
        path_like = (
            "\n" not in raw_entry
            and " " not in raw_entry
            and ("/" in raw_entry or raw_entry.endswith(".md") or raw_entry.startswith((".", "~")))
        )
        if path_like:
            path = _resolve_bound(base, raw_entry, where, boundary)
            if not path.is_file():
                raise ValueError(f"{where}: no file at {path}")
            try:
                parts.append((path, path.read_text(encoding="utf-8")))
            except (OSError, UnicodeDecodeError) as exc:
                raise ValueError(f"{where}: cannot read {path} ({exc})") from None
        elif allow_text:
            parts.append((None, raw_entry))
        else:
            raise ValueError(f"{where}: no file at {base / raw_entry}")
    return parts


def load_declarative(source: DeclarativeSource) -> LoadedDeclarative:
    agent_id = source.agent_id
    where = f"agents.{agent_id}"
    directory = source.directory
    dir_data: dict[str, Any] = {}
    if directory is not None:
        dir_data = _load_directory(directory, agent_id)

    inline = dict(source.inline)
    unknown = sorted(set(inline) - INLINE_AGENT_KEYS)
    if unknown:
        raise ValueError(f"{where}: {', '.join(unknown)} not supported")
    _reject_secrets(where, inline)

    fields: dict[str, Any] = {**dir_data, **inline}
    # Relative paths in agent.toml resolve against the agent directory but may not escape the deployment root
    # (or the agent directory itself when it was mounted from outside the deployment).
    config_root = source.config_dir.resolve()
    dir_boundary = config_root if directory is not None and directory.resolve().is_relative_to(config_root) else (
        directory.resolve() if directory is not None else config_root
    )
    field_base: dict[str, Path] = {}
    field_boundary: dict[str, Path] = {}
    for key in DIRECTORY_KEYS:
        if key in inline:
            field_base[key] = config_root
            field_boundary[key] = config_root
        elif key in dir_data and directory is not None:
            field_base[key] = directory
            field_boundary[key] = dir_boundary
        else:
            field_base[key] = config_root
            field_boundary[key] = config_root

    description = fields.get("description", "")
    if not isinstance(description, str):
        raise ValueError(f"{where}.description must be a string")

    workspace_raw = fields.get("workspace", "readonly")
    workspace = _workspace(workspace_raw, where)

    model_raw = fields.get("model")
    if model_raw is not None and (not isinstance(model_raw, str) or not model_raw.strip()):
        raise ValueError(f"{where}.model must be a non-empty string")
    effort_raw = fields.get("effort")
    if effort_raw is not None and effort_raw not in EFFORTS:
        raise ValueError(f"{where}.effort must be one of {', '.join(EFFORTS)}, got {effort_raw!r}")
    env_raw = fields.get("env", {})
    if not isinstance(env_raw, Mapping):
        raise ValueError(f"{where}.env must be a table")
    env = {str(k): str(v) for k, v in cast(Mapping[object, object], env_raw).items()}

    profile_item: dict[str, Any] = dict(source.executor_base)
    if "env" in fields:
        base_env_raw = source.executor_base.get("env", {})
        base_env = {str(k): str(v) for k, v in cast(Mapping[object, object], base_env_raw).items()} if isinstance(
            base_env_raw, Mapping) else {}
        profile_item["env"] = {**base_env, **env}
    if model_raw is not None:
        profile_item["model"] = model_raw.strip()
    if effort_raw is not None:
        profile_item["effort"] = str(effort_raw)
    try:
        profile = parse_profile(
            agent_id,
            profile_item,
            role=agent_id,
            launchers=dict(source.launchers),
            credential_proxy_url=source.credential_proxy_url,
            base_dir=source.config_dir,
            default_skills=(),
        )
    except ValueError as exc:
        raise ValueError(str(exc).replace(f"executors.{agent_id}", f"agents.{agent_id}", 1)) from None

    toolset_raw = fields.get("toolsets", [])
    toolset_names = _string_list(where, "toolsets", toolset_raw)
    if len(set(toolset_names)) != len(toolset_names):
        raise ValueError(f"{where}.toolsets lists a toolset twice")
    toolsets = resolve_toolsets(toolset_names)
    validate_toolset_workspaces(toolsets, workspace)

    workdir_raw = fields.get("workdir")
    workdir = ""
    if workdir_raw is not None:
        if not isinstance(workdir_raw, str) or not workdir_raw.strip():
            raise ValueError(f"{where}.workdir must be a non-empty string")
        workdir = str(_resolve_bound(field_base["workdir"], workdir_raw.strip(), f"{where}.workdir",
                                     field_boundary["workdir"]))

    skills_raw = fields.get("skills")
    skills: tuple[Path, ...] = ()
    if skills_raw is not None:
        entries = _string_list(where, "skills", skills_raw)
        skills = tuple(
            _resolve_skill(field_base["skills"], entry, f"{where}.skills", field_boundary["skills"])
            for entry in entries
        )

    report: dict[str, Any] | None = None
    if "report" in fields:
        report_raw = fields["report"]
        if isinstance(report_raw, str):
            _resolve_bound(field_base["report"], report_raw, f"{where}.report", field_boundary["report"])
        report = parse_report_schema(where, report_raw, field_base["report"])

    interactive_raw = fields.get("interactive", False)
    if not isinstance(interactive_raw, bool):
        raise ValueError(f"{where}.interactive must be true or false")

    parts: list[tuple[Path | None, str]] = []
    if directory is not None:
        docs: list[tuple[Path | None, str]] = []
        for name in (SOUL_FILE, SKILL_FILE):
            doc = directory / name
            if doc.is_file():
                try:
                    docs.append((doc, doc.read_text(encoding="utf-8")))
                except (OSError, UnicodeDecodeError) as exc:
                    raise ValueError(f"{where}: cannot read {doc} ({exc})") from None
        if not docs:
            raise ValueError(f"{where}.from: {directory} needs {SOUL_FILE} or {SKILL_FILE}")
        parts.extend(docs)
    if skills:
        for skill in skills:
            try:
                parts.append((skill, skill.read_text(encoding="utf-8")))
            except (OSError, UnicodeDecodeError) as exc:
                raise ValueError(f"{where}.skills: cannot read {skill} ({exc})") from None
    parts.extend(_instruction_parts(f"{where}.instructions", source.instructions_raw, config_root,
                                   allow_text=True, boundary=config_root))

    rendered: list[str] = []
    for path, text in parts:
        heading = f"# Instructions from {path.name}\n" if path is not None else "# Agent instructions\n"
        rendered.append(f"{heading}Trusted instructions from the Hibernaut deployment.\n\n{text.strip()}")
    instructions_text = "\n\n".join(rendered)

    return LoadedDeclarative(
        agent_id=agent_id,
        description=description.strip(),
        profile=profile,
        workspace=workspace,
        workdir=workdir,
        toolsets=toolsets,
        toolset_names=toolset_names,
        report=report,
        instructions_text=instructions_text,
        interactive=interactive_raw,
        skills=skills,
        directory=directory,
        executor_name=source.executor_name,
    )


def validate_declarative_inline_keys(agent_id: str, entry: Mapping[str, Any]) -> None:
    unknown = sorted(set(entry) - INLINE_AGENT_KEYS)
    if unknown:
        raise ValueError(f"agents.{agent_id}: {', '.join(unknown)} not supported")
