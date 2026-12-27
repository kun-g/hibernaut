from __future__ import annotations

import json
import os
import re
import subprocess
import tomllib
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Any, cast

from agent_runtime.adapters.executor_cli.claude_gate import claude_config_file
from agent_runtime.adapters.host_mcp import approval_entry, entry, name_for

_INSPECT_ERROR = "could not inspect the client's existing MCP configuration"


def _table(parent: dict[str, Any], key: str) -> dict[str, Any]:
    value = parent.get(key, {})
    if not isinstance(value, dict):
        raise ValueError(_INSPECT_ERROR)
    return cast(dict[str, Any], value)


def _json_table(path: Path) -> dict[str, Any] | None:
    try:
        text = path.read_text(encoding="utf-8")
    except FileNotFoundError:
        return None
    except (OSError, UnicodeError) as exc:
        raise ValueError(_INSPECT_ERROR) from exc
    try:
        raw: object = json.loads(text)
    except json.JSONDecodeError as exc:
        raise ValueError(_INSPECT_ERROR) from exc
    if not isinstance(raw, dict):
        raise ValueError(_INSPECT_ERROR)
    return cast(dict[str, Any], raw)


def _claude_entry_exists(alias: str, cwd: Path, env: Mapping[str, str]) -> bool:
    data = _json_table(claude_config_file(dict(env)))
    if data is not None:
        if alias in _table(data, "mcpServers"):
            return True
        projects = _table(data, "projects")
        local = _table(projects, os.path.realpath(cwd))
        if alias in _table(local, "mcpServers"):
            return True
    project_root = Path(os.path.realpath(cwd))
    for folder in (project_root, *project_root.parents):
        project = _json_table(folder / ".mcp.json")
        if project is not None and alias in _table(project, "mcpServers"):
            return True
    return False


def _codex_entry_exists(alias: str, env: Mapping[str, str]) -> bool:
    home = env.get("HOME")
    codex_home = env.get("CODEX_HOME") or str(Path(home or str(Path.home()), ".codex"))
    path = Path(codex_home) / "config.toml"
    try:
        text = path.read_text(encoding="utf-8")
    except FileNotFoundError:
        return False
    except (OSError, UnicodeError) as exc:
        raise ValueError(_INSPECT_ERROR) from exc
    try:
        data = tomllib.loads(text)
    except tomllib.TOMLDecodeError as exc:
        raise ValueError(_INSPECT_ERROR) from exc
    return alias in _table(data, "mcp_servers")


def native_entry_exists(command: str, alias: str, cwd: Path, env: Mapping[str, str]) -> bool:
    client = Path(command).name
    if client not in {"claude", "codex"} or not re.fullmatch(r"[a-zA-Z0-9_-]+", alias):
        raise ValueError("host MCP requires the claude or codex CLI and a valid server name")
    # Read the clients' own configuration files instead of matching mcp get's version-dependent prose.
    # A config that cannot be understood is refused, never treated as absent and overwritten.
    return _claude_entry_exists(alias, cwd, env) if client == "claude" else _codex_entry_exists(alias, env)


def install(profile: Path, client: str, alias: str, *, permission_prompt: bool = False) -> None:
    if permission_prompt and client != "claude":
        raise ValueError("the native permission prompt belongs to Claude Code")
    if permission_prompt:
        alias += "_approval"
    spec = approval_entry(profile) if permission_prompt else entry(profile, "scys")
    if native_entry_exists(client, alias, Path.cwd(), os.environ):
        raise ValueError("MCP name already registered; use a free --name when registering the host profile")
    if client == "claude":
        args = ["mcp", "add-json", "--scope", "local", alias, json.dumps(spec)]
    else:
        args = ["mcp", "add", alias, "--", spec["command"], *spec["args"]]
    subprocess.run([client, *args], check=True)


def injected_args(profile: Path, command: str, template: Sequence[str], cwd: Path,
                  env: Mapping[str, str]) -> list[str]:
    return inject_entry(name_for(profile), entry(profile, "scys"), command, template, cwd, env)


def inject_entry(alias: str, spec: dict[str, Any], command: str, template: Sequence[str],
                 cwd: Path, env: Mapping[str, str], *, exclusive: bool = False) -> list[str]:
    def occupied() -> list[str]:
        if exclusive:
            raise ValueError(f"the session-scoped MCP name {alias} is already in use")
        return args

    client = Path(command).name
    args = list(template)
    if client == "codex" and any(arg.split("=", 1)[0] == "--remote" for arg in args):
        if exclusive:
            raise ValueError("session-scoped MCP requires a local client")
        return args
    if "--strict-mcp-config" not in args and native_entry_exists(command, alias, cwd, env):
        return occupied()
    if client == "codex":
        for i, arg in enumerate(args):
            if arg in ("-c", "--config") and i + 1 < len(args):
                override = args[i + 1]
            elif arg.startswith("--config="):
                override = arg.partition("=")[2]
            else:
                continue
            key, _, _ = override.partition("=")
            if key.strip().startswith("mcp_servers"):
                # Parsing the key only also accepts Codex's unquoted string values.
                names = tomllib.loads(f"{key}=true").get("mcp_servers")
                if names is True or (isinstance(names, dict) and alias in names):
                    return occupied()
        value = f'{{command={json.dumps(spec["command"])},args={json.dumps(spec["args"])}}}'
        return ["-c", f"mcp_servers.{alias}={value}", *args]
    # Claude's variadic --mcp-config accepts many documents under one flag.
    # A second flag can hide the first. Leave a user's same-name definition in control.
    document = json.dumps({"mcpServers": {alias: spec}})
    insert_at = None
    for i, arg in enumerate(args):
        if arg == "--mcp-config" or arg.startswith("--mcp-config="):
            values = list(args[i + 1:])
            if "=" in arg:
                values.insert(0, arg.partition("=")[2])
            for value in values:
                if value.startswith("-") or "{prompt}" in value:
                    break
                raw: dict[str, Any] = json.loads(value if value.lstrip().startswith("{") else (cwd / value).read_text())
                if alias in raw.get("mcpServers", {}):
                    return occupied()
            insert_at = i + 1
    if insert_at is not None:
        args.insert(insert_at, document)
        return args
    return ["--mcp-config", document, *([] if args and args[0].startswith("-") else ["--"]), *args]
