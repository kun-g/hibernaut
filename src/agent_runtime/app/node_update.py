from __future__ import annotations

import asyncio
import contextlib
import functools
import logging
import os
import re
import subprocess
from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Final, Literal, Protocol

from agent_runtime import __version__

_log = logging.getLogger("agent_runtime.node_update")

# pull: the node keeps its own checkout on origin/main. restart: another process (the control host's auto-update)
# moves the checkout the node runs from, and the node only restarts onto it. off: neither.
UpdateMode = Literal["off", "pull", "restart"]
UPDATE_MODES: Final[tuple[UpdateMode, ...]] = ("off", "pull", "restart")
VERSION_LABEL: Final = "hb_version"
COMMIT_LABEL: Final = "hb_commit"
# The exit status of a node that stopped to restart onto new code; launchd (KeepAlive) and systemd (Restart=always)
# start it again.
RESTART_EXIT: Final = 75
_UPDATE_REF: Final = "refs/hibernaut/update-main"
_SHA: Final = re.compile(r"[0-9a-f]{40}")


@dataclass(frozen=True, slots=True)
class NodeUpdateConfig:
    mode: UpdateMode = "off"
    interval_seconds: float = 300.0


UPDATE_OFF: Final = NodeUpdateConfig()


def checkout_root() -> Path:
    # src/agent_runtime/app/node_update.py: the checkout this process runs from.
    return Path(__file__).resolve().parents[3]


def _git(root: Path, *args: str, timeout: float = 60) -> str:
    return subprocess.run(
        ["git", *args], cwd=root, env={**os.environ, "GIT_TERMINAL_PROMPT": "0"}, stdin=subprocess.DEVNULL,
        capture_output=True, text=True, timeout=timeout, check=True,
    ).stdout.strip()


def head_commit(root: Path) -> str | None:
    # Read from the files, not with git: it runs while the host assembles itself, where no process is started.
    try:
        dot = root / ".git"
        gitdir = (root / dot.read_text().removeprefix("gitdir:").strip()).resolve() if dot.is_file() else dot
        common = (gitdir / (gitdir / "commondir").read_text().strip()).resolve() if (gitdir / "commondir").is_file() \
            else gitdir
        head = (gitdir / "HEAD").read_text().strip()
        if not head.startswith("ref: "):
            return head if _SHA.fullmatch(head) else None
        ref = head.removeprefix("ref: ")
        for base in (gitdir, common):
            if (base / ref).is_file():
                return (base / ref).read_text().strip()
        packed = common / "packed-refs"
        for line in packed.read_text().splitlines() if packed.is_file() else ():
            sha, _, name = line.partition(" ")
            if name == ref and _SHA.fullmatch(sha):
                return sha
    except OSError:
        return None
    return None


@functools.cache
def running_commit() -> str | None:
    # The commit this process started from; the first call must come before anyone moves the checkout.
    return head_commit(checkout_root())


def host_labels() -> dict[str, str]:
    commit = running_commit()
    return {VERSION_LABEL: __version__, **({COMMIT_LABEL: commit} if commit else {})}


def commits_behind(root: Path, commit: str, ahead_of: str) -> int | None:
    # How many commits of ahead_of the commit lacks, read in root; None when root does not know one of them.
    if commit == ahead_of:
        return 0
    try:
        return int(_git(root, "rev-list", "--count", f"{commit}..{ahead_of}", timeout=10))
    except (OSError, subprocess.SubprocessError, ValueError):
        return None


class CheckoutFollower:
    def __init__(self, root: Path, mode: UpdateMode, git: Callable[..., str] | None = None) -> None:
        self._root = root
        self._mode: UpdateMode = mode
        self._git: Callable[..., str] = git or (lambda *args: _git(root, *args))

    def target(self, running: str, host: str | None) -> str | None:
        # The commit to restart onto, or None while the node runs the newest it may. host is the commit the control
        # host runs (it follows main itself): a pulling node goes to that one, so it is never ahead of the host.
        disk = self._git("rev-parse", "HEAD")
        want = disk
        if self._mode == "pull" and host is not None and host != disk and self._can_pull(disk, host):
            want = host
        return None if want == running else want

    def _can_pull(self, disk: str, host: str) -> bool:
        if self._git("status", "--porcelain"):
            _log.warning("not following the host: the checkout %s has local changes", self._root)
            return False
        self._git("fetch", "--quiet", "--no-tags", "--no-write-fetch-head", "origin", f"+refs/heads/main:{_UPDATE_REF}")
        try:
            self._git("merge-base", "--is-ancestor", host, _UPDATE_REF)
            self._git("merge-base", "--is-ancestor", disk, host)
        except subprocess.CalledProcessError:
            _log.warning("not following the host: %s is not on origin/main ahead of %s", host[:12], disk[:12])
            return False
        return True

    def apply(self, target: str) -> None:
        # Moves the checkout to target (pull only); the restart that follows loads it.
        if self._mode != "pull" or self._git("rev-parse", "HEAD") == target:
            return
        branch = self._git("branch", "--show-current")
        if branch == "main":
            self._git("merge", "--ff-only", "--no-overwrite-ignore", target)
        elif not branch:
            self._git("checkout", "--quiet", "--detach", target)
        else:
            raise RuntimeError(f"the checkout is on branch {branch!r}, not main or a detached HEAD")


class Drainable(Protocol):
    def try_drain(self) -> bool: ...

    def resume_accepting(self) -> None: ...


async def follow_main(
    node: Drainable, follower: CheckoutFollower, running: str, *, host: Callable[[], str | None], interval: float,
    stop: asyncio.Event, retry_interval: float = 30.0,
) -> bool:
    # True once the node is idle, holds no new Run and its checkout is on the newer commit: it is to restart.
    # A node with Runs in flight is left alone and asked again every retry_interval seconds.
    wait = interval
    while not stop.is_set():
        with contextlib.suppress(TimeoutError):
            await asyncio.wait_for(stop.wait(), timeout=wait)
            return False
        wait = interval
        try:
            target = await asyncio.to_thread(follower.target, running, host())
        except (OSError, subprocess.SubprocessError) as exc:
            _log.warning("update check failed: %s", exc)
            continue
        if target is None:
            continue
        if not node.try_drain():
            _log.info("update to %s waits for the runs in progress", target[:12])
            wait = min(interval, retry_interval)
            continue
        try:
            await asyncio.to_thread(follower.apply, target)
        except (OSError, subprocess.SubprocessError, RuntimeError) as exc:
            node.resume_accepting()
            _log.warning("update to %s failed: %s; staying on %s", target[:12], exc, running[:12])
            continue
        _log.info("restarting idle node from %s onto %s", running[:12], target[:12])
        return True
    return False


@dataclass(frozen=True, slots=True)
class NodeSeen:
    runner_id: str
    online: bool
    labels: Mapping[str, str]


def node_versions(
    nodes: Iterable[NodeSeen], *, host_commit: str | None, behind: Callable[[str, str], int | None],
) -> dict[str, Any]:
    # What code each node runs next to the control host's, which follows main. A node that reports no commit
    # predates the hb_commit label and is not compared.
    runners: list[dict[str, Any]] = []
    for node in sorted(nodes, key=lambda n: n.runner_id):
        commit = node.labels.get(COMMIT_LABEL) or None
        lag = behind(commit, host_commit) if commit and host_commit else None
        runners.append({
            "runner_id": node.runner_id,
            "online": node.online,
            "version": node.labels.get(VERSION_LABEL) or None,
            "commit": commit[:12] if commit else None,
            "behind_host": None if lag is None else lag > 0,
            "commits_behind": lag,
        })
    return {
        "host": {"version": __version__, "commit": host_commit[:12] if host_commit else None},
        "runners": runners,
    }


class StatusReader(Protocol):
    def report(self, *, hours: int, timer_runs: int) -> dict[str, Any]: ...


class WithNodeVersions:
    # runtime_status with the nodes' code versions; they live in this process, not in hibernaut.db.
    def __init__(self, reader: StatusReader, nodes: Callable[[], dict[str, Any]]) -> None:
        self._reader = reader
        self._nodes = nodes

    def report(self, *, hours: int, timer_runs: int) -> dict[str, Any]:
        report = self._reader.report(hours=hours, timer_runs=timer_runs)
        report["nodes"] = self._nodes()
        return report
