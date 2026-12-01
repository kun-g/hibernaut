from __future__ import annotations

import json
import os
import re
import subprocess
import tomllib
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Any

from agent_runtime.adapters.host_mcp import approval_entry, entry, name_for


def native_entry_exists(command: str, alias: str, cwd: Path, env: Mapping[str, str]) -> bool:
    if Path(command).name not in {"claude", "codex"} or not re.fullmatch(r"[a-zA-Z0-9_-]+", alias):
        raise ValueError("host MCP requires the claude or codex CLI and a valid server name")
    result = subprocess.run([command, "mcp", "get", alias], cwd=cwd, env=env, timeout=20,
                            stdout=subprocess.PIPE, stderr=subprocess.STDOUT, check=False)
    if result.returncode == 0:
        return True
    # An invalid profile or policy refusal must never be taken as permission to replace an entry.
    output = result.stdout.decode(errors="replace")
    if (f"No MCP server named '{alias}' found." in output
            or f'No MCP server named "{alias}".' in output):
        return False
    raise ValueError("could not inspect the client's existing MCP configuration")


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
