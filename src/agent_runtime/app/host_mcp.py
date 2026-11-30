from __future__ import annotations

import argparse
import asyncio
import os
import signal
import subprocess
from pathlib import Path

from agent_runtime.adapters.executor_cli.host_mcp import install
from agent_runtime.adapters.host_mcp import ALIAS, SERVICES, connect, name_for, private_profile, register, serving


async def serve(profile: Path) -> None:
    stopped = asyncio.Event()
    loop = asyncio.get_running_loop()
    loop.add_signal_handler(signal.SIGTERM, stopped.set)
    async with serving(profile):
        await stopped.wait()


def main(argv: list[str]) -> None:
    parser = argparse.ArgumentParser(prog="python -m agent_runtime.app.main host-mcp")
    commands = parser.add_subparsers(dest="action", required=True)
    for action in ("register", "serve", "install", "connect", "revoke"):
        p = commands.add_parser(action)
        p.add_argument("profile", type=Path)
        if action == "register":
            p.add_argument("--name", default=ALIAS)
            p.add_argument("--origin", default="https://mcp.scys.com", help="SCYS origin or isolated loopback fixture")
            p.add_argument("--codex-home", type=Path, default=Path(os.environ.get("CODEX_HOME") or Path.home() / ".codex"))
        elif action == "install":
            p.add_argument("client", choices=("claude", "codex"))
        elif action == "connect":
            p.add_argument("service", choices=SERVICES)
    args = parser.parse_args(argv)
    try:
        if args.action == "register":
            register(args.profile, args.codex_home, args.name, args.origin)
        elif args.action == "serve":
            asyncio.run(serve(args.profile))
        elif args.action == "install":
            install(args.profile, args.client, name_for(args.profile))
        elif args.action == "revoke":
            (private_profile(args.profile) / "grant").unlink(missing_ok=True)
        else:
            connect(args.profile, args.service)
    except (OSError, ValueError, subprocess.SubprocessError) as exc:
        parser.exit(1, f"host MCP: {exc}\n")
    except KeyboardInterrupt:
        pass
