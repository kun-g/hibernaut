from __future__ import annotations

import logging
import os
import subprocess
import threading
from pathlib import Path

_log = logging.getLogger(__name__)
_TIMEOUT = 120.0
# No hook of the project runs inside Hibernaut.
_CONFIG = ("-c", "core.hooksPath=/dev/null", "-c", "core.fsmonitor=false")
_LOCKS: dict[Path, threading.Lock] = {}
_LOCKS_GUARD = threading.Lock()


class _GitFailed(Exception):
    pass


def follow_origin(checkout: Path) -> str:
    # Brings a project's main checkout to its origin's default branch before a read-only role starts there, so the
    # AGENTS.md its CLI loads and the files it reads are the project's current ones. A checkout that holds local work
    # (changes, other commits, another branch) is left as it is. Returns "" when the checkout is current, otherwise
    # a note for the role's prompt that says what is stale and how to read origin's files instead.
    checkout = checkout.resolve()
    if _runs_hibernaut(checkout):
        # scripts/run_updating.py moves this one and restarts on the new code; moved here first, it would see nothing.
        return ""
    with _lock(checkout):
        try:
            note = _follow(checkout)
        except (OSError, subprocess.TimeoutExpired, _GitFailed) as exc:
            note = (f"The main checkout {checkout} could not be compared with origin ({exc}); its files, including "
                    "AGENTS.md, may be outdated.")
    if note:
        _log.warning("%s", note)
    return note


def _runs_hibernaut(checkout: Path) -> bool:
    try:
        cwd = Path.cwd().resolve()
    except OSError:
        cwd = None
    return Path(__file__).resolve().is_relative_to(checkout) or (cwd is not None and cwd.is_relative_to(checkout))


def _lock(checkout: Path) -> threading.Lock:
    with _LOCKS_GUARD:
        return _LOCKS.setdefault(checkout, threading.Lock())


def _git(checkout: Path, *args: str, ok: tuple[int, ...] = (0,)) -> str:
    env = {k: v for k, v in os.environ.items() if not k.startswith("GIT_")} | {"GIT_TERMINAL_PROMPT": "0"}
    done = subprocess.run(["git", *_CONFIG, *args], cwd=checkout, env=env, stdin=subprocess.DEVNULL,
                          capture_output=True, text=True, timeout=_TIMEOUT, check=False)
    if done.returncode not in ok:
        raise _GitFailed(f"git {args[0]} exited {done.returncode}: {done.stderr.strip()[-500:]}")
    return done.stdout.strip()


def _follow(checkout: Path) -> str:
    if not _git(checkout, "config", "--get", "remote.origin.url", ok=(0, 1)):
        # Nothing to follow.
        return ""
    tracking = _git(checkout, "symbolic-ref", "-q", "--short", "refs/remotes/origin/HEAD", ok=(0, 1))
    if not tracking.startswith("origin/"):
        return (f"The main checkout {checkout} does not record origin's default branch (refs/remotes/origin/HEAD), so "
                "Hibernaut cannot bring it up to date; its files, including AGENTS.md, may be outdated.")
    default = tracking.removeprefix("origin/")
    unreached = ""
    try:
        _git(checkout, "fetch", "--quiet", "--no-tags", "origin", f"+refs/heads/{default}:refs/remotes/{tracking}")
    except (_GitFailed, subprocess.TimeoutExpired) as exc:
        unreached = f"origin could not be reached ({exc}), so {tracking} is as last fetched"
    head = _git(checkout, "rev-parse", "HEAD")
    target = _git(checkout, "rev-parse", f"refs/remotes/{tracking}^{{commit}}")
    branch = _git(checkout, "symbolic-ref", "-q", "--short", "HEAD", ok=(0, 1))
    changed = _git(checkout, "--no-optional-locks", "status", "--porcelain", "--untracked-files=normal").splitlines()
    ahead = int(_git(checkout, "rev-list", "--count", f"{target}..{head}"))
    held: list[str] = []
    if branch != default:
        held.append(f"it is on {f'branch {branch}' if branch else 'a detached HEAD'}, not {default}")
    if changed:
        held.append(f"it has local changes ({len(changed)} paths)")
    if ahead:
        held.append(f"it has {ahead} commits that are not on {tracking}")
    if head != target and not held:
        try:
            _git(checkout, "merge", "--ff-only", "--no-overwrite-ignore", "--quiet", target)
            head = target
        except (_GitFailed, subprocess.TimeoutExpired) as exc:
            held.append(f"the fast-forward failed ({exc})")
    if unreached:
        held.insert(0, unreached)
    if not held:
        return ""
    behind = int(_git(checkout, "rev-list", "--count", f"{head}..{target}"))
    lag = f"{behind} commits behind {tracking} ({target[:12]})" if behind else f"at the commit of {tracking}"
    return (f"The main checkout {checkout} may be outdated: {'; '.join(held)}. It is at {head[:12]}, {lag}, so "
            f"its files, including the AGENTS.md loaded for you, may differ from the project's current ones. Read "
            f"those from origin instead, for example git show {tracking}:AGENTS.md. Say so in your result so a person "
            "can look at the checkout.")
