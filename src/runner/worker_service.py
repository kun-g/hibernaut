# Standalone writable Runner node for SDE runs (docs/runner.md §11): python -m runner.worker_service --config <toml>.
# Several slots, writable hb-* worktrees behind workspace_write_refusal, every tool call put to Hibernaut's
# PermissionPort, and optionally the CLI in a visible Orca terminal.
from __future__ import annotations

import math
import re
import sys
import tomllib
from collections.abc import Mapping
from pathlib import Path
from typing import Any, Final, cast
from urllib.parse import urlsplit

from runner.cli_drivers import CLIDriver, TemplateCLIDriver, ToolHookStyle
from runner.config import parse_runner_config
from runner.orca_terminal import OrcaCLIDriver
from runner.protocol import DriverKind
from runner.protocol_check import PROTOCOL_CHECK_EXECUTOR_ID
from runner.service import RELAY_PATH, RunnerServiceConfig, run_service
from runner.workspace_guard import WORKSPACE_WRITE_TOOLS, workspace_write_refusal

_LOOPBACK: Final = "127.0.0.1"
_NAME_RE: Final = re.compile(r"[A-Za-z0-9][A-Za-z0-9._-]{0,63}")
_TABLES: Final[Mapping[str, frozenset[str]]] = {
    "runner": frozenset(
        {
            "runner_id",
            "max_concurrent",
            "worktree_backend",
            "interactive_surface",
            "readonly_only",
            "state_dir",
            "logs_dir",
            "labels",
        }
    ),
    "namespaces": frozenset(),
    "projects": frozenset(),
    "relay": frozenset({"url", "token_file", "ca_file"}),
    "executors": frozenset(),
}
_EXECUTOR_KEYS: Final = frozenset({"cli", "command", "model", "interactive", "idle_timeout_seconds"})

_CLAUDE_WRITE_ARGS: Final = (
    "-p",
    "--output-format",
    "stream-json",
    "--verbose",
    "--tools",
    ",".join(WORKSPACE_WRITE_TOOLS),
    "--strict-mcp-config",
)
_CLAUDE_WRITE_ENV: Final[Mapping[str, str]] = {
    "CLAUDE_CODE_DISABLE_ATTACHMENTS": "1",
}


def worker_driver(
    executor_id: str,
    *,
    cli: DriverKind,
    command: str,
    model: str | None = None,
    interactive: bool = False,
    idle_timeout_seconds: float | None = 300.0,
) -> CLIDriver:
    hook: ToolHookStyle | None
    if cli == "claude":
        args = (*_CLAUDE_WRITE_ARGS, *(("--model", model) if model is not None else ()))
        resume_args = (*args, "--resume", "{native_session_id}")
        hook = "claude"
        base = TemplateCLIDriver(
            executor_id=executor_id,
            driver_kind="claude",
            command=command,
            args=args,
            resume_args=resume_args,
            env=dict(_CLAUDE_WRITE_ENV),
            default_idle_timeout_seconds=idle_timeout_seconds,
            supports_stream_json=True,
            pass_prompt_via_stdin=True,
            calls_tools=True,
            tool_hook=hook,
        )
    elif cli == "grok":
        base = TemplateCLIDriver(
            executor_id=executor_id,
            driver_kind="grok",
            command=command,
            args=("-p",),
            default_idle_timeout_seconds=idle_timeout_seconds,
            pass_prompt_via_stdin=True,
            calls_tools=True,
            tool_hook="grok",
        )
    elif cli == "cursor-agent":
        base = TemplateCLIDriver(
            executor_id=executor_id,
            driver_kind="cursor-agent",
            command=command,
            args=("-p",),
            default_idle_timeout_seconds=idle_timeout_seconds,
            pass_prompt_via_stdin=True,
            calls_tools=True,
            tool_hook="cursor-agent",
        )
    else:
        raise ValueError(f"unsupported worker cli {cli!r}; expected claude, grok, or cursor-agent")

    return OrcaCLIDriver(base=base) if interactive else base


def _parse_worker_drivers(raw: object, *, node_surface: str) -> dict[str, CLIDriver]:
    if not isinstance(raw, Mapping) or not raw:
        raise ValueError("at least one [executors.<id>] is required")
    drivers: dict[str, CLIDriver] = {}
    for name, table in cast(Mapping[str, Any], raw).items():
        if not _NAME_RE.fullmatch(name) or name == PROTOCOL_CHECK_EXECUTOR_ID:
            raise ValueError(f"executors.{name}: the name cannot be used")
        if not isinstance(table, Mapping):
            raise ValueError(f"[executors.{name}] must be a table")
        item = cast(Mapping[str, Any], table)
        if extra := sorted(set(item) - _EXECUTOR_KEYS):
            raise ValueError(f"[executors.{name}] has unknown keys: {', '.join(extra)}")
        cli_raw = item.get("cli", "claude")
        if cli_raw not in ("claude", "grok", "cursor-agent"):
            raise ValueError(f"executors.{name}.cli must be claude, grok, or cursor-agent")
        command = item.get("command")
        if not isinstance(command, str) or not Path(command).is_absolute():
            raise ValueError(f"executors.{name}.command must be an absolute path")
        model = item.get("model")
        if model is not None and (not isinstance(model, str) or not _NAME_RE.fullmatch(model)):
            raise ValueError(f"executors.{name}.model must be a valid model name")
        interactive = item.get("interactive", node_surface == "orca")
        if not isinstance(interactive, bool):
            raise ValueError(f"executors.{name}.interactive must be true or false")
        if interactive and node_surface != "orca":
            raise ValueError(f'executors.{name}.interactive = true needs runner.interactive_surface = "orca"')
        idle_raw = item.get("idle_timeout_seconds", 300.0)
        if isinstance(idle_raw, bool) or not isinstance(idle_raw, (int, float)) or not 0 < idle_raw < math.inf:
            raise ValueError(f"executors.{name}.idle_timeout_seconds must be a positive number")
        idle = float(idle_raw)
        drivers[name] = worker_driver(
            name,
            cli=cast(DriverKind, cli_raw),
            command=command,
            model=model,
            interactive=interactive,
            idle_timeout_seconds=idle,
        )
    return drivers


def parse_worker_service_config(raw: Mapping[str, Any], *, base_dir: Path) -> RunnerServiceConfig:
    unknown = sorted(set(raw) - set(_TABLES))
    if unknown:
        raise ValueError(f"unknown tables: {', '.join(unknown)}")
    for name, keys in _TABLES.items():
        table = raw.get(name)
        if not isinstance(table, Mapping):
            raise ValueError(f"[{name}] is required")
        extra = sorted(str(k) for k in cast(Mapping[str, Any], table) if keys and k not in keys)
        if extra:
            raise ValueError(f"[{name}] has unknown keys: {', '.join(extra)}")

    config = parse_runner_config(raw, base_dir=base_dir)
    if config.readonly_only:
        raise ValueError("runner.worker_service requires runner.readonly_only = false (use agent_service for read-only)")
    if not config.projects:
        raise ValueError("at least one [projects.<key>] is required")
    hb = config.namespaces.get("hb")
    if set(config.namespaces) != {"hb"} or hb is None or hb.allowed_callers != ("hibernaut",):
        raise ValueError('[namespaces] must be only hb, with allowed_callers = ["hibernaut"]')
    # An Orca terminal opens in an Orca worktree; a plain git worktree is unknown to Orca.
    if config.interactive_surface == "orca" and config.worktree_backend != "orca":
        raise ValueError('runner.interactive_surface = "orca" needs runner.worktree_backend = "orca"')

    relay = cast(Mapping[str, Any], raw["relay"])
    url = str(relay.get("url", ""))
    ca_raw = str(relay.get("ca_file", "")).strip()
    try:
        parsed = urlsplit(url)
        port = parsed.port
    except ValueError:
        parsed, port = None, None
    loopback = parsed is not None and (parsed.scheme, parsed.netloc) == ("ws", f"{_LOOPBACK}:{port}")
    direct = (
        parsed is not None
        and parsed.scheme == "wss"
        and bool(parsed.hostname)
        and port is not None
        and not (parsed.username or parsed.password)
    )
    if parsed is None or not (loopback or direct) or parsed.path != RELAY_PATH or parsed.query or parsed.fragment:
        raise ValueError(f"relay.url must be ws://{_LOOPBACK}:<port>{RELAY_PATH} or wss://<host>:<port>{RELAY_PATH}")
    if direct and not ca_raw:
        raise ValueError("relay.ca_file is required with wss: the hub's certificate must chain to it")
    if loopback and ca_raw:
        raise ValueError("relay.ca_file is for wss only")
    token_raw = str(relay.get("token_file", "")).strip()
    if not token_raw:
        raise ValueError("relay.token_file is required")

    drivers = _parse_worker_drivers(raw.get("executors"), node_surface=config.interactive_surface)
    token_path = Path(token_raw).expanduser()
    if not token_path.is_absolute():
        token_path = base_dir / token_path
    ca_path: Path | None = None
    if ca_raw:
        p_ca = Path(ca_raw).expanduser()
        ca_path = p_ca if p_ca.is_absolute() else base_dir / p_ca

    return RunnerServiceConfig(
        runner=config,
        relay_url=url,
        token_file=token_path,
        drivers=drivers,
        tool_guard=workspace_write_refusal,
        ca_file=ca_path,
    )


def load_worker_service_config(path: Path) -> RunnerServiceConfig:
    resolved = path.expanduser().resolve()
    return parse_worker_service_config(tomllib.loads(resolved.read_text(encoding="utf-8")), base_dir=resolved.parent)


def main(argv: list[str] | None = None) -> int:
    return run_service(
        argv,
        prog="python -m runner.worker_service",
        description="Standalone writable multi-slot SDE Runner node",
        load=load_worker_service_config,
    )


if __name__ == "__main__":
    sys.exit(main())
