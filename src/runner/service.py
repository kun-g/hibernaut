# Standalone Runner process of the read-only pilot: python -m runner.service --config runner.toml (docs/runner.md §9).
from __future__ import annotations

import argparse
import asyncio
import fcntl
import json
import logging
import os
import ssl
import signal
import sys
import tomllib
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Final, cast
from collections.abc import Callable, Mapping
from urllib.parse import urlsplit

from runner.check_driver import ProtocolCheckDriver
from runner.cli_drivers import CLIDriver, TemplateCLIDriver
from runner.config import RunnerConfig, parse_runner_config
from runner.daemon import RunnerDaemon, ToolGuard
from runner.transport.auth import read_relay_token
from runner.transport.relay_client import RunnerRelayAgent

_log = logging.getLogger("runner.service")

RELAY_PATH: Final = "/ws/runner"
_LOOPBACK: Final = "127.0.0.1"
_TABLES: Final[Mapping[str, frozenset[str]]] = {
    "runner": frozenset(
        {"runner_id", "max_concurrent", "worktree_backend", "interactive_surface", "readonly_only", "state_dir",
         "logs_dir", "labels"}
    ),
    "namespaces": frozenset({"hb"}),
    "projects": frozenset(),
    "relay": frozenset({"url", "token_file", "ca_file"}),
}


def service_drivers() -> dict[str, CLIDriver]:
    # The only program this service can start. No configuration adds another: an agent CLI has its own service
    # (runner.agent_service), and the pilot's relay does not admit it.
    driver = ProtocolCheckDriver()
    return {driver.executor_id: driver}


@dataclass(frozen=True, slots=True)
class RunnerServiceConfig:
    runner: RunnerConfig
    relay_url: str
    token_file: Path
    drivers: Mapping[str, CLIDriver] = field(default_factory=service_drivers)
    tool_guard: ToolGuard | None = None
    # wss only: the one CA the hub's certificate must chain to.
    ca_file: Path | None = None

    def open_daemon(self) -> RunnerDaemon:
        return RunnerDaemon(self.runner, drivers=self.drivers, tool_guard=self.tool_guard)

    def ssl_context(self) -> ssl.SSLContext | None:
        if self.ca_file is None:
            return None
        return ssl.create_default_context(cafile=str(self.ca_file))


def parse_service_config(raw: Mapping[str, Any], *, base_dir: Path) -> RunnerServiceConfig:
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
    for ok, message in (
        (config.max_concurrent == 1, "runner.max_concurrent must be 1 (one slot)"),
        (config.readonly_only, "runner.readonly_only must be true"),
        (config.worktree_backend == "git", 'runner.worktree_backend must be "git"'),
        (config.interactive_surface == "none", 'runner.interactive_surface must be "none"'),
        (
            config.namespaces["hb"].allowed_callers == ("hibernaut",),
            'namespaces.hb.allowed_callers must be ["hibernaut"]',
        ),
        (len(config.projects) == 1, "exactly one [projects.<key>] is required"),
    ):
        if not ok:
            raise ValueError(message)
    relay = cast(Mapping[str, Any], raw["relay"])
    url = str(relay.get("url", ""))
    ca_raw = str(relay.get("ca_file", "")).strip()
    try:
        parsed = urlsplit(url)
        port = parsed.port
    except ValueError:
        parsed, port = None, None
    # Plain ws only to this machine (the end of an encrypted tunnel); across a network, wss to a hub whose certificate
    # chains to ca_file and nothing else.
    loopback = parsed is not None and (parsed.scheme, parsed.netloc) == ("ws", f"{_LOOPBACK}:{port}")
    direct = parsed is not None and parsed.scheme == "wss" and bool(parsed.hostname) and port is not None and not (
        parsed.username or parsed.password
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
    return RunnerServiceConfig(
        runner=config, relay_url=url, token_file=_under(base_dir, token_raw),
        ca_file=_under(base_dir, ca_raw) if ca_raw else None,
    )


def _under(base_dir: Path, raw: str) -> Path:
    path = Path(raw).expanduser()
    return path if path.is_absolute() else base_dir / path


def load_service_config(path: Path) -> RunnerServiceConfig:
    resolved = path.expanduser().resolve()
    return parse_service_config(tomllib.loads(resolved.read_text(encoding="utf-8")), base_dir=resolved.parent)


def _check_paths(config: RunnerServiceConfig) -> None:
    for project in config.runner.projects.values():
        if not (project.checkout_path / ".git").exists():
            raise ValueError(f"projects.{project.project_key}.checkout_path {project.checkout_path} is not a git checkout")
    for driver in config.drivers.values():
        if isinstance(driver, TemplateCLIDriver) and not (
            Path(driver.command).is_file() and os.access(driver.command, os.X_OK)
        ):
            raise ValueError(f"executors.{driver.executor_id}.command {driver.command} is not an executable file")
    # A missing or unreadable CA file fails here, before the service dials out with it.
    config.ssl_context()


def _lock_state_dir(state_dir: Path) -> int:
    # One service per state directory: a second one would take over the Relay connection and the workspaces.
    state_dir.mkdir(parents=True, exist_ok=True, mode=0o700)
    fd = os.open(state_dir / "runner.lock", os.O_RDWR | os.O_CREAT | os.O_CLOEXEC, 0o600)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except OSError:
        os.close(fd)
        raise ValueError(f"another runner service holds {state_dir}/runner.lock") from None
    return fd


async def serve(config: RunnerServiceConfig, token: str, stop: asyncio.Event) -> int:
    daemon = config.open_daemon()
    agent = RunnerRelayAgent(daemon=daemon, hub_url=config.relay_url, token=token, ssl_context=config.ssl_context())
    stopping = asyncio.ensure_future(stop.wait())
    try:
        await agent.start()
        _log.info("runner %s serving %s", config.runner.runner_id, config.relay_url)
        finished = asyncio.ensure_future(agent.wait_finished())
        await asyncio.wait({stopping, finished}, return_when=asyncio.FIRST_COMPLETED)
        # The agent ends on its own only when another connection took over this runner_id: exit for the supervisor.
        return 0 if stop.is_set() else 1
    finally:
        stopping.cancel()
        # Cancels the run in progress and waits until its process group is gone and its worktree removed.
        await agent.stop()
        daemon.close()
        _log.info("runner %s stopped", config.runner.runner_id)


async def _main(config: RunnerServiceConfig, token: str) -> int:
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, stop.set)
    return await serve(config, token, stop)


def run_service(
    argv: list[str] | None, *, prog: str, description: str, load: Callable[[Path], RunnerServiceConfig]
) -> int:
    parser = argparse.ArgumentParser(prog=prog, description=description)
    parser.add_argument("--config", required=True, type=Path, help="Path to runner.toml")
    parser.add_argument("--check", action="store_true", help="Validate the configuration, print the capabilities, exit")
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s", stream=sys.stderr)
    try:
        config = load(args.config)
        _check_paths(config)
        token = read_relay_token(config.token_file)
        lock = _lock_state_dir(config.runner.state_dir)
    except (OSError, ValueError, KeyError) as exc:
        print(f"[runner] {type(exc).__name__}: {exc}", file=sys.stderr, flush=True)
        return 2
    try:
        if args.check:
            daemon = config.open_daemon()
            print(json.dumps(daemon.capabilities_sync().to_dict(), ensure_ascii=False, indent=2))
            daemon.close()
            return 0
        return asyncio.run(_main(config, token))
    finally:
        os.close(lock)


def main(argv: list[str] | None = None) -> int:
    return run_service(
        argv, prog="python -m runner.service", description="Standalone read-only Runner", load=load_service_config
    )


if __name__ == "__main__":
    sys.exit(main())
