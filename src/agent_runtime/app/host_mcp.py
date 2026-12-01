from __future__ import annotations

import argparse
import asyncio
import contextlib
import functools
import json
import os
import signal
import re
import secrets
import sys
import subprocess
from pathlib import Path

from agent_runtime.adapters.executor_cli.approval_terminal import confirm_search
from agent_runtime.adapters.executor_cli.host_mcp import install
from agent_runtime.adapters.permissions import AutoModePermissionAdapter
from agent_runtime.adapters.executor_cli.process import terminate
from agent_runtime.adapters.gitlab_merge_mcp import merge_client_env, merge_launch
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


async def launch_merge(profile: Path, client: str, args: list[str], resume: str | None) -> int:
    profile = private_profile(profile)
    binding = resume or secrets.token_hex(16)
    if not re.fullmatch(r"[0-9a-f]{32}", binding):
        raise ValueError("invalid merge session handle")
    record = profile / f"manual-{binding}.json"
    identity = {"client": client, "workdir": str(Path.cwd())}
    if resume:
        if json.loads(record.read_text()) != identity:
            raise ValueError("resume the original client in its original work directory")
    else:
        with record.open("x") as stream:
            json.dump(identity, stream)
    print(f"GitLab merge session: {binding} (reuse with --resume-binding)", file=sys.stderr, flush=True)
    env = merge_client_env(os.environ)
    async with merge_launch(profile, f"manual/{client}", binding, client, args, Path.cwd(), env,
                            AutoModePermissionAdapter()) as launched:
        proc = await asyncio.create_subprocess_exec(client, *launched, env=env)
        try:
            return await proc.wait()
        finally:
            await terminate(proc)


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
    merge = commands.add_parser("launch-merge", help="launch one local CLI with session-scoped GitLab merge tools")
    merge.add_argument("profile", type=Path)
    merge.add_argument("--resume-binding")
    merge.add_argument("client", choices=("claude", "codex"))
    merge.add_argument("args", nargs=argparse.REMAINDER)
    args = parser.parse_args(argv)
    try:
        if args.action == "launch-merge":
            raise SystemExit(asyncio.run(launch_merge(args.profile, args.client, args.args, args.resume_binding)))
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
    except (OSError, KeyError, TypeError, ValueError, subprocess.SubprocessError) as exc:
        parser.exit(1, f"host MCP: {exc}\n")
    except KeyboardInterrupt:
        pass
