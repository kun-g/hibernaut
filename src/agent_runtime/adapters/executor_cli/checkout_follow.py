from __future__ import annotations

import asyncio
import logging
import os
import subprocess
import threading
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from pathlib import Path

_log = logging.getLogger(__name__)
_TIMEOUT = 120.0
# No hook of the project runs inside Hibernaut.
_CONFIG = ("-c", "core.hooksPath=/dev/null", "-c", "core.fsmonitor=false")


@dataclass
class _Checkout:
    # Held while the checkout is compared and moved; whoever starts reading waits for a move to finish.
    moving: threading.Lock = field(default_factory=threading.Lock)
    # Runs started on it and not ended, counted under _GUARD.
    readers: int = 0


_GUARD = threading.Lock()
_CHECKOUTS: dict[Path, _Checkout] = {}


class _GitFailed(Exception):
    def __init__(self, brief: str, detail: str) -> None:
        super().__init__(f"{brief}: {detail}" if detail else brief)
        # What a prompt may carry; the detail (git's stderr, which a remote or credential helper writes) is only logged.
        self.brief = brief


@asynccontextmanager
async def reading(checkout: Path) -> AsyncGenerator[str]:
    # A read-only run in a project's main checkout, where its CLI loads the project's AGENTS.md by itself. As it starts,
    # the checkout is brought to origin's default branch, unless it holds local work (changes, other commits, another
    # branch) or another run is reading it, which then sees no file change under it. Yields "" when the checkout is
    # current, otherwise a note for the prompt that says how it is behind.
    checkout = checkout.resolve()
    with _GUARD:
        state = _CHECKOUTS.setdefault(checkout, _Checkout())
        state.readers += 1
    try:
        yield await asyncio.to_thread(_start, checkout, state)
    finally:
        with _GUARD:
            state.readers -= 1


def _start(checkout: Path, state: _Checkout) -> str:
    if _runs_hibernaut(checkout):
        # scripts/run_updating.py moves this one and restarts on the new code; moved here first, it would see nothing.
        return ""
    with state.moving:
        with _GUARD:
            alone = state.readers == 1
        try:
            note = _follow(checkout, move=alone)
        except (OSError, subprocess.TimeoutExpired, ValueError) as exc:
            note = (f"The main checkout {checkout} could not be compared with origin ({type(exc).__name__}); its files, "
                    "including the AGENTS.md loaded for you, may be outdated.")
            _log.warning("%s: %s", note, exc)
            return note
        except _GitFailed as exc:
            note = (f"The main checkout {checkout} could not be compared with origin ({exc.brief}); its files, "
                    "including the AGENTS.md loaded for you, may be outdated.")
            _log.warning("%s: %s", note, exc)
            return note
    if note:
        _log.warning("%s", note)
    return note


def _runs_hibernaut(checkout: Path) -> bool:
    try:
        cwd = Path.cwd().resolve()
    except OSError:
        cwd = None
    return Path(__file__).resolve().is_relative_to(checkout) or (cwd is not None and cwd.is_relative_to(checkout))


def _git(checkout: Path, *args: str, ok: tuple[int, ...] = (0,)) -> str:
    env = {k: v for k, v in os.environ.items() if not k.startswith("GIT_")} | {"GIT_TERMINAL_PROMPT": "0"}
    try:
        done = subprocess.run(["git", *_CONFIG, *args], cwd=checkout, env=env, stdin=subprocess.DEVNULL,
                              capture_output=True, text=True, timeout=_TIMEOUT, check=False)
    except subprocess.TimeoutExpired as exc:
        raise _GitFailed(f"git {args[0]} timed out after {_TIMEOUT:.0f}s", "") from exc
    if done.returncode not in ok:
        raise _GitFailed(f"git {args[0]} exited {done.returncode}", done.stderr.strip()[-500:])
    return done.stdout.strip()


def _remote_default(checkout: Path) -> str:
    # The branch origin's HEAD names now; "" when origin names none.
    for line in _git(checkout, "ls-remote", "--symref", "origin", "HEAD").splitlines():
        ref, _, name = line.partition("\t")
        if name == "HEAD" and ref.startswith("ref: refs/heads/"):
            return ref.removeprefix("ref: refs/heads/")
    return ""


def _follow(checkout: Path, *, move: bool) -> str:
    top = _git(checkout, "rev-parse", "--show-toplevel", ok=(0, 128))
    if not top or not _git(checkout, "config", "--get", "remote.origin.url", ok=(0, 1)):
        # No repository, or one without origin: nothing to follow.
        return ""
    if Path(top).resolve() != checkout:
        return (f"The main checkout {checkout} is a directory inside the repository {top}, which Hibernaut does not "
                "move; its files, including the AGENTS.md loaded for you, may be outdated.")
    offline = ""
    try:
        default = _remote_default(checkout)
    except _GitFailed as exc:
        _log.warning("origin of %s could not be asked for its default branch: %s", checkout, exc)
        offline = f"origin could not be reached ({exc.brief})"
        cached = _git(checkout, "symbolic-ref", "-q", "--short", "refs/remotes/origin/HEAD", ok=(0, 1))
        default = cached.removeprefix("origin/") if cached.startswith("origin/") else ""
    if not default:
        return (f"The main checkout {checkout} cannot be brought up to date: origin's default branch is not known; its "
                "files, including the AGENTS.md loaded for you, may be outdated.")
    tracking = f"origin/{default}"
    if not offline:
        try:
            _git(checkout, "fetch", "--quiet", "--no-tags", "--no-write-fetch-head", "origin",
                 f"+refs/heads/{default}:refs/remotes/{tracking}")
        except _GitFailed as exc:
            _log.warning("origin of %s could not be fetched: %s", checkout, exc)
            offline = f"origin could not be fetched ({exc.brief})"
    head = _git(checkout, "rev-parse", "HEAD")
    target = _git(checkout, "rev-parse", "--verify", "-q", f"refs/remotes/{tracking}^{{commit}}", ok=(0, 1))
    if not target:
        return (f"The main checkout {checkout} cannot be brought up to date: {tracking} has never been fetched; its "
                "files, including the AGENTS.md loaded for you, may be outdated.")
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
        if not move:
            held.append("another run is reading it")
        else:
            try:
                _git(checkout, "merge", "--ff-only", "--no-overwrite-ignore", "--quiet", target)
                head = target
            except _GitFailed as exc:
                _log.warning("%s could not be fast-forwarded: %s", checkout, exc)
                held.append(f"the fast-forward failed ({exc.brief})")
    if offline:
        held.insert(0, f"{offline}, so {tracking} is as last fetched")
    if not held:
        return ""
    behind = int(_git(checkout, "rev-list", "--count", f"{head}..{target}"))
    where = (f"{behind} commits behind {tracking} ({target[:12]})" if behind
             else f"at the commit of {tracking}" if head == target else f"with everything {tracking} has")
    return (f"The main checkout {checkout} may be outdated: {'; '.join(held)}. It is at {head[:12]}, {where}. Its "
            "files, including the AGENTS.md loaded for you, may differ from the project's current ones.")
