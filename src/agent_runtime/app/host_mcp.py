from __future__ import annotations

import argparse
import asyncio
import contextlib
import functools
import os
import signal
import subprocess
from pathlib import Path

from agent_runtime.adapters.executor_cli.approval_terminal import confirm_search
from agent_runtime.adapters.executor_cli.host_mcp import install
from agent_runtime.adapters.host_mcp import ALIAS, SERVICES, connect, name_for, private_profile, register, serving


async def serve(profile: Path, *, claude_approvals: bool = False) -> None:
    stopped = asyncio.Event()
    loop = asyncio.get_running_loop()
    loop.add_signal_handler(signal.SIGTERM, stopped.set)
    with contextlib.ExitStack() as stack:
        confirm = None
        if claude_approvals:
            tty = stack.enter_context(open("/dev/tty", "w", encoding="utf-8", opener=_open_tty))
            if os.tcgetpgrp(tty.fileno()) != os.getpgrp():
                raise ValueError("start the approval console in its own foreground terminal")
            confirm = functools.partial(confirm_search, tty)
        async with serving(profile, confirm):
            await stopped.wait()


def _open_tty(path: str, _flags: int) -> int:
    return os.open(path, os.O_RDWR | os.O_NOCTTY)


def main(argv: list[str]) -> None:
    parser = argparse.ArgumentParser(prog="python -m agent_runtime.app.main host-mcp")
    commands = parser.add_subparsers(dest="action", required=True)
    for action in ("register", "serve", "install", "connect", "revoke", "claude-permission"):
        p = commands.add_parser(action)
        p.add_argument("profile", type=Path)
        if action == "register":
            p.add_argument("--name", default=ALIAS)
            p.add_argument("--origin", default="https://mcp.scys.com", help="SCYS origin or isolated loopback fixture")
            p.add_argument("--codex-home", type=Path, default=Path(os.environ.get("CODEX_HOME") or Path.home() / ".codex"))
        elif action == "serve":
            p.add_argument("--claude-approvals", action="store_true", help="ask on this foreground terminal")
        elif action == "install":
            p.add_argument("client", choices=("claude", "codex"))
            p.add_argument("--approval-prompt", action="store_true", help="register only the Claude operator prompt")
        elif action == "connect":
            p.add_argument("service", choices=SERVICES)
    args = parser.parse_args(argv)
    try:
        if args.action == "register":
            register(args.profile, args.codex_home, args.name, args.origin)
        elif args.action == "serve":
            asyncio.run(serve(args.profile, claude_approvals=args.claude_approvals))
        elif args.action == "install":
            install(args.profile, args.client, name_for(args.profile), permission_prompt=args.approval_prompt)
        elif args.action == "claude-permission":
            connect(args.profile, "scys", permission_prompt=True)
        elif args.action == "revoke":
            (private_profile(args.profile) / "grant").unlink(missing_ok=True)
        else:
            connect(args.profile, args.service)
    except (OSError, ValueError, subprocess.SubprocessError) as exc:
        parser.exit(1, f"host MCP: {exc}\n")
    except KeyboardInterrupt:
        pass
