# Reclaims a task's worktree on a writable Runner node once the task ended without a merge (abandoned, stopped, its
# session closed): the SDE reclaims it itself only after a merge. Requests are recorded in node_workspaces and sent
# from this host's event loop: at once, again whenever a node connects, and every interval while any wait.
from __future__ import annotations

import asyncio
import base64
import binascii
import logging
import os
import subprocess
import sys
import tempfile
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path

from agent_runtime.adapters.delivery.pr_delivery import remote_env
from agent_runtime.adapters.storage_sqlite.node_workspaces import NodeWorkspaceRecord, SQLiteNodeWorkspaceStore
from runner.protocol import ReclaimRequest, ReclaimResult, RunnerPort

NAMESPACE = "hb"
ABANDONED_REFS = "refs/hb-abandoned"
# Waiting rows are tried again this often even when no node connects (a run on the worktree ended, say).
DEFAULT_RETRY_SECONDS = 300.0

_log = logging.getLogger(__name__)


@dataclass(frozen=True, slots=True)
class NodeReclaimTarget:
    # The project's checkout on this host, where what the node hands back is kept, and the remote its bundles build on.
    checkout: Path
    remote: str


@dataclass(frozen=True, slots=True)
class NodeReclaimOutcome:
    work_key: str
    runner_id: str
    reclaimed: bool
    reason: str
    kept_ref: str = ""


def _stderr(line: str) -> None:
    print(line, file=sys.stderr, flush=True)


def _git(cwd: Path, *args: str, env: dict[str, str] | None = None) -> subprocess.CompletedProcess[str]:
    return subprocess.run(["git", *args], cwd=cwd, capture_output=True, text=True, check=False, env=env)


def keep_bundle(checkout: Path, bundle: bytes, *, remote: str, runner_id: str, branch: str, head: str) -> str:
    # Keeps the node's HEAD under refs/hb-abandoned/<node>/<branch> in this host's checkout, a new name when that one
    # is taken by another commit. Returns the ref.
    _git(checkout, "fetch", "--quiet", remote, env=remote_env(os.environ))  # the bundle's prerequisites
    with tempfile.TemporaryDirectory(prefix="hb-node-leftovers-") as tmp:
        path = Path(tmp) / "leftovers.bundle"
        path.write_bytes(bundle)
        got = _git(checkout, "fetch", "--quiet", str(path), "HEAD")
    if got.returncode != 0 or _git(checkout, "cat-file", "-e", f"{head}^{{commit}}").returncode != 0:
        raise RuntimeError(f"cannot take in {head[:12]} from the bundle: "
                           f"{(got.stderr or got.stdout).strip()[:300] or 'the commit is not in it'}")
    base = f"{ABANDONED_REFS}/{runner_id}/{branch}"
    for n in range(1, 100):
        ref = base if n == 1 else f"{base}-{n}"
        there = _git(checkout, "rev-parse", "--verify", "--quiet", ref).stdout.strip()
        if there == head:
            return ref
        if not there:
            made = _git(checkout, "update-ref", ref, head, "")
            if made.returncode == 0:
                return ref
            raise RuntimeError(f"cannot write {ref}: {(made.stderr or made.stdout).strip()[:300]}")
    raise RuntimeError(f"every name under {base} is taken")


class NodeWorkspaceReclaimer:
    def __init__(
        self,
        *,
        store: SQLiteNodeWorkspaceStore,
        runner: RunnerPort,
        target_for: Callable[[str], NodeReclaimTarget | None],
        log: Callable[[str], None] = _stderr,
    ) -> None:
        self._store = store
        self._runner = runner
        self._target_for = target_for
        self._log = log
        self._reported: dict[tuple[str, str], str] = {}
        self._loop: asyncio.AbstractEventLoop | None = None
        self._wakeup: asyncio.Event | None = None

    def request(self, work_key: str, *, owner_scope: str | None, cause: str) -> int:
        # Any thread. owner_scope None: every inbox's row of this workspaces-table key.
        moved = self._store.request(work_key, owner_scope=owner_scope, cause=cause)
        if moved:
            self._log(f"[hibernaut] [node-reclaim] {work_key}: to be reclaimed on its node ({cause})")
            self.wake()
        return moved

    def unreclaimed(self) -> list[NodeWorkspaceRecord]:
        return self._store.unreclaimed()

    def node_online(self, runner_id: str) -> None:
        self.wake()

    def wake(self) -> None:
        loop, wakeup = self._loop, self._wakeup
        if loop is None or wakeup is None or loop.is_closed():
            return
        try:
            loop.call_soon_threadsafe(wakeup.set)
        except RuntimeError:
            pass  # the loop is closing; what waits is sent by the next process

    async def run_forever(
        self,
        *,
        interval_seconds: float = DEFAULT_RETRY_SECONDS,
        stop_event: asyncio.Event,
        halt: asyncio.Event | None = None,
    ) -> None:
        self._loop, self._wakeup = asyncio.get_running_loop(), asyncio.Event()
        events = [e for e in (stop_event, halt) if e is not None]
        try:
            while not any(e.is_set() for e in events):
                self._wakeup.clear()
                try:
                    await self.drain_once()
                except Exception:  # noqa: BLE001 -- a failed round (database busy) must not stop the services
                    _log.exception("node workspace reclaim round failed")
                waits = [asyncio.ensure_future(e.wait()) for e in (*events, self._wakeup)]
                try:
                    await asyncio.wait(waits, timeout=interval_seconds, return_when=asyncio.FIRST_COMPLETED)
                finally:
                    for w in waits:
                        w.cancel()
        finally:
            self._loop, self._wakeup = None, None

    async def drain_once(self) -> list[NodeReclaimOutcome]:
        outcomes: list[NodeReclaimOutcome] = []
        for row in await asyncio.to_thread(self._store.pending):
            outcome = await self._reclaim(row)
            outcomes.append(outcome)
            self._report(row, outcome)
        return outcomes

    async def _reclaim(self, row: NodeWorkspaceRecord) -> NodeReclaimOutcome:
        def waiting(reason: str, runner_id: str = "") -> NodeReclaimOutcome:
            return NodeReclaimOutcome(row.work_key, runner_id or row.runner_id, False, reason)

        try:
            res = await self._runner.reclaim_workspace(ReclaimRequest(
                namespace=NAMESPACE, project_key=row.project_key, owner_scope=row.owner_scope, work_key=row.work_key,
                keep_leftovers=True,
            ))
        except Exception as exc:  # noqa: BLE001 -- the node went away mid-call; the row waits for it
            outcome = waiting(f"{type(exc).__name__}: {exc}")
            await asyncio.to_thread(self._store.settle, row, reclaimed=False, result=outcome.reason)
            return outcome
        runner_id = res.runner_id or row.runner_id
        if res.status == "not_found":
            # No node holds it (it never reached one, or a person removed it there): nothing is left to reclaim.
            reason = f"nothing on any node: {res.reason}"
            await asyncio.to_thread(self._store.settle, row, reclaimed=True, result=reason, runner_id=runner_id)
            return NodeReclaimOutcome(row.work_key, runner_id, True, reason)
        if not res.reclaimed:
            blockers = f" ({', '.join(res.blockers)})" if res.blockers else ""
            outcome = waiting(f"{res.status}{blockers}: {res.reason}", runner_id)
            await asyncio.to_thread(self._store.settle, row, reclaimed=False, result=outcome.reason,
                                    runner_id=runner_id)
            return outcome
        kept_ref, kept = await asyncio.to_thread(self._keep, row, res, runner_id)
        reason = f"{res.reason}; {kept}" if kept else res.reason
        if not await asyncio.to_thread(self._store.settle, row, reclaimed=True, result=reason, runner_id=runner_id,
                                       kept_ref=kept_ref):
            reason += " (a new turn made the row active meanwhile)"
        return NodeReclaimOutcome(row.work_key, runner_id, True, reason, kept_ref)

    def _keep(self, row: NodeWorkspaceRecord, res: ReclaimResult, runner_id: str) -> tuple[str, str]:
        # The node already removed the worktree; its branch there still holds everything, so a failure here loses
        # nothing and is only reported.
        if not res.bundle or not res.kept_head:
            return "", ""
        node_copy = f"still on {runner_id} as {res.branch_kept} at {res.kept_head[:12]}"
        target = self._target_for(row.project_key)
        if target is None:
            return "", f"not kept here (project {row.project_key!r} is not configured); {node_copy}"
        try:
            bundle = base64.b64decode(res.bundle, validate=True)
            ref = keep_bundle(target.checkout, bundle, remote=target.remote, runner_id=runner_id,
                              branch=res.branch_kept or row.work_key, head=res.kept_head)
        except (binascii.Error, ValueError, OSError, RuntimeError) as exc:
            return "", f"not kept here ({exc}); {node_copy}"
        return ref, f"kept here as {ref}"

    def _report(self, row: NodeWorkspaceRecord, outcome: NodeReclaimOutcome) -> None:
        key = (row.owner_scope, row.work_key)
        where = f"on {outcome.runner_id}" if outcome.runner_id else "on its node"
        if outcome.reclaimed:
            self._reported.pop(key, None)
            self._log(f"[hibernaut] [node-reclaim] reclaimed {row.work_key} {where}: {outcome.reason}")
            return
        if self._reported.get(key) == outcome.reason:
            return
        self._reported[key] = outcome.reason
        self._log(f"[hibernaut] [node-reclaim] kept {row.work_key} {where} for now: {outcome.reason}")
