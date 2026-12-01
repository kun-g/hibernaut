#!/usr/bin/env python3
"""Keep the query clones of Runner nodes at the repository's main.

    python3 refresh_clones.py --clone ~/runner-agent/hibernaut [--url URL] [--branch main] [--peer HOST:CLONE:BUNDLE]...

A read-only Run resets its worktree to the clone's origin/<branch> (src/runner/worktree.py), so updating that ref is all
a node needs: no restart. The clone on this Mac fetches it from URL, an anonymous read of the public repository. A peer
that cannot reach URL gets it as a git bundle, copied over the SSH this Mac already has and fetched by the peer from the
bundle; the peer keeps no credential. CLONE and BUNDLE on a peer are relative to its home unless absolute. One log line
per clone and run; exit status 1 when any clone was not brought up to date. Install and removal: REMOTE.md.
"""
from __future__ import annotations

import argparse
import shlex
import subprocess
import sys
import tempfile
import time
from pathlib import Path

URL = "https://github.com/kun-g/hibernaut.git"
SSH = "ssh -o BatchMode=yes -o ConnectTimeout=15"
SCP = "scp -q -o BatchMode=yes -o ConnectTimeout=15"


def log(message: str) -> None:
    print(f"{time.strftime('%Y-%m-%dT%H:%M:%S%z')} {message}", flush=True)


def run(args: list[str], *, timeout: float = 300, check: bool = True) -> str:
    done = subprocess.run(args, capture_output=True, text=True, timeout=timeout, check=False)
    if check and done.returncode != 0:
        raise RuntimeError(f"{shlex.join(args[:3])}… exited {done.returncode}: {(done.stderr or done.stdout).strip()}")
    return done.stdout.strip()


def _remote_path(path: str) -> str:
    return shlex.quote(path) if path.startswith("/") else '"$HOME"/' + shlex.quote(path)


def refresh_peer(spec: str, *, clone: Path, ref: str, head: str, ssh: list[str], scp: list[str]) -> None:
    host, peer_clone, bundle = spec.split(":", 2)
    git = f"git -C {_remote_path(peer_clone)}"
    current = run([*ssh, host, f"{git} rev-parse --verify -q {ref} || true"])
    if current == head:
        log(f"{host}: {ref} already at {head[:12]}")
        return
    with tempfile.TemporaryDirectory() as tmp:
        local = Path(tmp) / "source.bundle"
        run(["git", "-C", str(clone), "bundle", "create", "-q", str(local), ref])
        # Written beside the bundle and renamed: a fetch never reads a half-copied file.
        run([*scp, str(local), f"{host}:{bundle}.tmp"])
    target = _remote_path(bundle)
    fetched = run([*ssh, host, f"set -e; mv -f {target}.tmp {target}; {git} fetch --quiet {target} +{ref}:{ref}; "
                               f"{git} rev-parse {ref}"])
    if fetched != head:
        raise RuntimeError(f"{ref} is {fetched[:12]} after the fetch, not {head[:12]}")
    log(f"{host}: {ref} {current[:12] or 'none'} -> {head[:12]}")


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--clone", required=True, type=Path)
    parser.add_argument("--url", default=URL)
    parser.add_argument("--branch", default="main")
    parser.add_argument("--peer", action="append", default=[], metavar="HOST:CLONE:BUNDLE")
    parser.add_argument("--ssh", default=SSH, help=argparse.SUPPRESS)
    parser.add_argument("--scp", default=SCP, help=argparse.SUPPRESS)
    args = parser.parse_args(argv)
    clone = args.clone.expanduser()
    ref = f"refs/remotes/origin/{args.branch}"
    try:
        before = run(["git", "-C", str(clone), "rev-parse", "--verify", "-q", ref], check=False)
        run(["git", "-C", str(clone), "fetch", "--quiet", args.url, f"+refs/heads/{args.branch}:{ref}"])
        head = run(["git", "-C", str(clone), "rev-parse", ref])
    except (RuntimeError, subprocess.TimeoutExpired) as exc:
        log(f"this Mac: not refreshed: {exc}")
        return 1
    log(f"this Mac: {ref} {before[:12] or 'none'} -> {head[:12]}" if before != head else f"this Mac: {ref} already at {head[:12]}")
    failed = False
    for spec in args.peer:
        try:
            refresh_peer(spec, clone=clone, ref=ref, head=head, ssh=shlex.split(args.ssh), scp=shlex.split(args.scp))
        except (RuntimeError, ValueError, subprocess.TimeoutExpired) as exc:
            log(f"{spec.split(':', 1)[0]}: not refreshed: {exc}")
            failed = True
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
