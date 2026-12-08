from __future__ import annotations

import argparse
import asyncio
import json
import os
import sys
from pathlib import Path

from connectors import host


def main(argv: list[str]) -> None:
    # Standalone use, without Hibernaut: the host connector's hard whitelist is its only policy.
    parser = argparse.ArgumentParser(prog="python -m connectors")
    commands = parser.add_subparsers(dest="action", required=True)
    for action in ("register", "serve", "entry", "connect", "revoke", "claude-permission"):
        p = commands.add_parser(action)
        p.add_argument("profile", type=Path)
        if action == "register":
            p.add_argument("--service", choices=host.SERVICES, default="scys")
            p.add_argument("--name")
            p.add_argument("--origin", help="SCYS origin or isolated loopback fixture")
            p.add_argument("--codex-home", type=Path, default=Path(os.environ.get("CODEX_HOME") or Path.home() / ".codex"))
        elif action == "serve":
            p.add_argument("--claude-approvals", action="store_true", help="ask on this foreground terminal")
        elif action == "entry":
            p.add_argument("--approval-prompt", action="store_true", help="print the Claude operator prompt entry")
        elif action == "connect":
            p.add_argument("service", choices=host.SERVICES)
    args = parser.parse_args(argv)
    try:
        if args.action == "register":
            name = f"host_{args.service}" if args.name is None else args.name
            host.register(args.profile, args.codex_home, name, args.origin, args.service)
        elif args.action == "serve":
            asyncio.run(host.serve(args.profile, claude_approvals=args.claude_approvals))
        elif args.action == "entry":
            spec = host.approval_entry(args.profile) if args.approval_prompt else host.entry(args.profile, host.registered_service(args.profile))
            print(json.dumps(spec))
        elif args.action == "claude-permission":
            host.connect(args.profile, host.registered_service(args.profile), permission_prompt=True)
        elif args.action == "revoke":
            host.revoke(args.profile)
        else:
            host.connect(args.profile, args.service)
    except (OSError, KeyError, TypeError, ValueError) as exc:
        parser.exit(1, f"connectors: {exc}\n")
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main(sys.argv[1:])
