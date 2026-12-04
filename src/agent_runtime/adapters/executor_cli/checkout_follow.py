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
class _Repository:
    # Held while the checkout is compared and moved: a run starting meanwhile waits until the move is done.
    moving: threading.Lock = field(default_factory=threading.Lock)
    # Runs admitted (started reading) and not ended, counted under _GUARD.
    readers: int = 0


@dataclass(frozen=True, slots=True)
class Stale:
    # For the prompt: why the checkout may not hold the project's current files; "" when it does.
    note: str = ""
    # The fetched origin branch the current files can be read from instead, and the commit it was verified at; both ""
    # when there is none.
    origin: str = ""
    commit: str = ""


@dataclass
class _Ticket:
    # One run's admission, under _GUARD: the start's thread admits it unless the run was abandoned first.
    repository: _Repository | None = None
    abandoned: bool = False


_GUARD = threading.Lock()
# Keyed by the repository's top directory, so runs in a directory inside it count as its readers.
_REPOSITORIES: dict[Path, _Repository] = {}


class _GitFailed(Exception):
    def __init__(self, brief: str, detail: str) -> None:
        super().__init__(f"{brief}: {detail}" if detail else brief)
        # What a prompt may carry; the detail (git's stderr, which a remote or credential helper writes) is only logged.
        self.brief = brief


@asynccontextmanager
async def reading(checkout: Path, *, follow: bool = True) -> AsyncGenerator[Stale]:
    # A read-only run in a project's main checkout, where its CLI loads the project's AGENTS.md by itself. As it starts,
    # the checkout is brought to origin's default branch (follow=False: only waited for), unless it holds local work
    # (changes, other commits, another branch) or another run is reading it, which sees no file change under it.
    ticket = _Ticket()
    try:
        stale = await asyncio.to_thread(_start, checkout.resolve(), follow, ticket)
    except BaseException:
        # Cancelled while the thread runs on (it cannot be stopped): it admits nobody after this, or the run leaves.
        _leave(ticket)
        raise
    try:
        yield stale
    finally:
        _leave(ticket)


def _leave(ticket: _Ticket) -> None:
    with _GUARD:
        ticket.abandoned = True
        if ticket.repository is not None:
            ticket.repository.readers -= 1
            ticket.repository = None


def _start(checkout: Path, follow: bool, ticket: _Ticket) -> Stale:
    try:
        top = _git(checkout, "rev-parse", "--show-toplevel", ok=(0, 128))
    except (OSError, _GitFailed) as exc:
        _log.warning("%s could not be identified as a repository: %s", checkout, exc)
        # Kept still under its own name, as far as other runs name it the same way.
        top, unknown = str(checkout), Stale(f"The main checkout {checkout} could not be compared with origin; its "
                                             "files, including the AGENTS.md loaded for you, may be outdated.")
    else:
        if not top:
            # No repository: nothing to follow or keep still.
            return Stale()
        unknown = None
    with _GUARD:
        repository = _REPOSITORIES.setdefault(Path(top).resolve(), _Repository())
    with repository.moving:
        stale = unknown or (_compare(checkout, Path(top).resolve(), repository) if follow else Stale())
        with _GUARD:
            if not ticket.abandoned:
                repository.readers += 1
                ticket.repository = repository
    if stale.note:
        _log.warning("%s", stale.note)
    return stale


def _compare(checkout: Path, top: Path, repository: _Repository) -> Stale:
    if _runs_hibernaut(checkout):
        # scripts/run_updating.py moves this one and restarts on the new code; moved here first, it would see nothing.
        return Stale()
    try:
        if not _git(checkout, "config", "--get", "remote.origin.url", ok=(0, 1)):
            # Nothing to follow.
            return Stale()
        if top != checkout:
            return Stale(f"The main checkout {checkout} is a directory inside the repository {top}, which Hibernaut does "
                         "not move; its files, including the AGENTS.md loaded for you, may be outdated.")
        with _GUARD:
            alone = repository.readers == 0
        return _follow(checkout, move=alone)
    except (OSError, ValueError, _GitFailed) as exc:
        brief = exc.brief if isinstance(exc, _GitFailed) else type(exc).__name__
        _log.warning("%s could not be compared with origin: %s", checkout, exc)
        return Stale(f"The main checkout {checkout} could not be compared with origin ({brief}); its files, including "
                     "the AGENTS.md loaded for you, may be outdated.")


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


def _follow(checkout: Path, *, move: bool) -> Stale:
    offline = ""
    try:
        default = _remote_default(checkout)
    except _GitFailed as exc:
        _log.warning("origin of %s could not be asked for its default branch: %s", checkout, exc)
        offline = f"origin could not be reached ({exc.brief})"
        cached = _git(checkout, "symbolic-ref", "-q", "--short", "refs/remotes/origin/HEAD", ok=(0, 1))
        default = cached.removeprefix("origin/") if cached.startswith("origin/") else ""
    if not default:
        return Stale(f"The main checkout {checkout} cannot be brought up to date: origin's default branch is not known; "
                     "its files, including the AGENTS.md loaded for you, may be outdated.")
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
        return Stale(f"The main checkout {checkout} cannot be brought up to date: {tracking} has never been fetched; "
                     "its files, including the AGENTS.md loaded for you, may be outdated.")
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
        return Stale()
    behind = int(_git(checkout, "rev-list", "--count", f"{head}..{target}"))
    where = (f"{behind} commits behind {tracking} ({target[:12]})" if behind
             else f"at the commit of {tracking}" if head == target else f"with everything {tracking} has")
    return Stale(f"The main checkout {checkout} may be outdated: {'; '.join(held)}. It is at {head[:12]}, {where}. Its "
                 "files, including the AGENTS.md loaded for you, may differ from the project's current ones.", tracking,
                 target)
