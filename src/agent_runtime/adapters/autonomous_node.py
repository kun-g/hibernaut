from __future__ import annotations

import asyncio
import contextlib
import json
import logging
import sqlite3
import threading
import time
from collections import Counter
from collections.abc import Callable, Mapping, Sequence
from contextvars import ContextVar
from dataclasses import dataclass
from pathlib import Path
from typing import Any, cast

from agent_runtime.adapters.autonomous_protocol import (
    AUTONOMOUS_ENVELOPE_KEY,
    AUTONOMOUS_OUTCOME_KEY,
    WorkspaceRoute,
    envelope_delivery,
    serialize_outcome,
    unpack_envelope,
)
from agent_runtime.core.models import (
    Event,
    ForwardRefused,
    PermissionDecision,
    RunOutcome,
    TimerKind,
    TimerSpec,
    new_id,
)
from agent_runtime.core.ports import ExecutorPort, MemoryPort, PermissionPort, RunCapabilities, TimerPort
from runner.protocol import (
    ErrorKind,
    ExecutorCapability,
    InteractiveSurfaceKind,
    InterruptRequest,
    InterruptResult,
    ReclaimRequest,
    ReclaimResult,
    RunIdentity,
    RunRequest,
    RunResult,
    RunnerCapabilities,
    SlotSnapshot,
    ToolAuthorizer,
    ToolCall,
    ToolDecision,
    WorktreeBackendKind,
    run_identity,
    utc_now_iso,
)

notice_run_id: ContextVar[str] = ContextVar("autonomous_notice_run", default="")

# How long a tool call of a Run waits for the control host to come back after its connection dropped: below the
# 120 s hook timeout the CLIs are given, above a control host's usual restart.
REATTACH_SECONDS = 90.0

ReclaimHandler = Callable[[ReclaimRequest, bool], ReclaimResult]
# The executor that runs one Run, given its project, the executor configured here and the project's delivery the
# control host sent (None: the project has no delivery there). Raises ValueError for settings this node cannot use.
DeliveryAdopter = Callable[[str, ExecutorPort, Mapping[str, Any] | None], ExecutorPort]


class AutonomousWorktreeRegistry:
    # Persists active work_keys on this autonomous node so hello() reconciles affinity with the Hub after reconnect.
    def __init__(self, db_path: Path | None = None) -> None:
        self._lock = threading.RLock()
        self._conn: sqlite3.Connection | None = None
        self._mem: set[tuple[str, str, str, str]] = set()
        if db_path is not None:
            db_path.parent.mkdir(parents=True, exist_ok=True)
            self._conn = sqlite3.connect(str(db_path), check_same_thread=False)
            self._conn.execute("PRAGMA journal_mode=WAL")
            self._conn.execute("PRAGMA busy_timeout=5000")
            self._conn.execute(
                """
                CREATE TABLE IF NOT EXISTS autonomous_worktrees (
                    namespace TEXT NOT NULL,
                    project_key TEXT NOT NULL,
                    owner_scope TEXT NOT NULL,
                    work_key TEXT NOT NULL,
                    updated_at TEXT NOT NULL,
                    PRIMARY KEY (namespace, project_key, owner_scope, work_key)
                )
                """
            )
            self._conn.execute(
                "CREATE TABLE IF NOT EXISTS autonomous_receipts (run_id TEXT PRIMARY KEY, identity TEXT NOT NULL, "
                "result TEXT NOT NULL)"
            )
            self._conn.commit()

    def close(self) -> None:
        with self._lock:
            if self._conn is not None:
                self._conn.close()
                self._conn = None

    def receipt(self, run_id: str) -> tuple[RunIdentity, RunResult] | None:
        if self._conn is None:
            return None
        with self._lock:
            row = self._conn.execute("SELECT identity, result FROM autonomous_receipts WHERE run_id=?", (run_id,)).fetchone()
        return ((cast(RunIdentity, tuple(json.loads(row[0]))), RunResult.from_dict(json.loads(row[1])))
                if row else None)

    def save_receipt(self, identity: RunIdentity, result: RunResult) -> None:
        if self._conn is not None:
            with self._lock, self._conn:
                self._conn.execute("INSERT OR REPLACE INTO autonomous_receipts VALUES (?, ?, ?)",
                                   (result.run_id, json.dumps(identity), json.dumps(result.to_dict())))

    def contains(self, key: tuple[str, str, str, str]) -> bool:
        with self._lock:
            if self._conn is None:
                return key in self._mem
            return self._conn.execute("SELECT 1 FROM autonomous_worktrees WHERE namespace=? AND project_key=? "
                                      "AND owner_scope=? AND work_key=?", key).fetchone() is not None

    def register(self, *, namespace: str, project_key: str, owner_scope: str, work_key: str) -> None:
        with self._lock:
            self._mem.add((namespace, project_key, owner_scope, work_key))
            if self._conn is not None:
                self._conn.execute(
                    """
                    INSERT INTO autonomous_worktrees (namespace, project_key, owner_scope, work_key, updated_at)
                    VALUES (?, ?, ?, ?, ?)
                    ON CONFLICT(namespace, project_key, owner_scope, work_key)
                    DO UPDATE SET updated_at = excluded.updated_at
                    """,
                    (namespace, project_key, owner_scope, work_key, utc_now_iso()),
                )
                self._conn.commit()

    def remove(self, *, namespace: str, project_key: str, owner_scope: str, work_key: str) -> None:
        with self._lock:
            self._mem.discard((namespace, project_key, owner_scope, work_key))
            if self._conn is not None:
                self._conn.execute(
                    """
                    DELETE FROM autonomous_worktrees
                    WHERE namespace = ? AND project_key = ? AND owner_scope = ? AND work_key = ?
                    """,
                    (namespace, project_key, owner_scope, work_key),
                )
                self._conn.commit()

    def list_ready_work_keys(self) -> list[dict[str, str]]:
        with self._lock:
            if self._conn is not None:
                rows = self._conn.execute(
                    "SELECT namespace, project_key, owner_scope, work_key FROM autonomous_worktrees"
                ).fetchall()
                keys = [(str(r[0]), str(r[1]), str(r[2]), str(r[3])) for r in rows]
            else:
                keys = sorted(self._mem)
        return [
            {"namespace": ns, "project_key": pk, "owner_scope": os_, "work_key": wk}
            for ns, pk, os_, wk in keys
        ]


class _NoopMemory(MemoryPort):
    def load_baseline(self) -> dict[str, str]:
        return {}

    def read_on_demand(self, path: str) -> str:
        return ""

    def write(self, path: str, content: str) -> None:
        pass


class _NoopTimers(TimerPort):
    def schedule(
        self,
        kind: TimerKind,
        due_at: str,
        payload: dict[str, Any],
        recurrence_seconds: int | None = None,
        *,
        inbox_id: str = "default",
        session_id: str | None = None,
    ) -> str:
        return new_id("tmr")

    def fire_configured(self, timer: TimerSpec, event: Event, next_due_at: str) -> bool:
        return False

    def fetch_due(self, now_iso: str) -> list[TimerSpec]:
        return []

    def mark_triggered(self, timer_id: str, next_due_at: str | None = None) -> None:
        pass


class _RelayPermissionProxy:
    # Bridges synchronous PermissionPort.check(...) inside the node's execution thread to the Hub's async
    # ToolAuthorizer over the reverse WebSocket on relay_loop (different thread => zero deadlock).
    def __init__(
        self,
        *,
        run_id: str,
        authorizer: ToolAuthorizer | None,
        relay_loop: asyncio.AbstractEventLoop,
        timeout_seconds: float = 30.0,
        reattach_seconds: float = REATTACH_SECONDS,
    ) -> None:
        self._run_id = run_id
        self._authorizer = authorizer
        self._relay_loop = relay_loop
        self._timeout = timeout_seconds
        self._reattach = reattach_seconds
        self._changed = threading.Condition()
        self._generation = 0

    def attach(self, authorizer: ToolAuthorizer) -> None:
        # The control host sent the Run again (it restarted, or its connection dropped): its calls go there now.
        with self._changed:
            self._authorizer = authorizer
            self._generation += 1
            self._changed.notify_all()

    def check(self, tool_name: str, args: dict[str, Any]) -> PermissionDecision:
        call = ToolCall(
            run_id=self._run_id,
            call_id=new_id("req"),
            tool_name=tool_name,
            args=dict(args),
        )
        deadline = time.monotonic() + self._reattach
        while True:
            with self._changed:
                auth, generation = self._authorizer, self._generation
            if auth is None:
                return PermissionDecision(action="block", reason="no hub tool authorizer attached")

            async def _ask(a: ToolAuthorizer = auth) -> ToolDecision:
                return await a(call)

            fut = asyncio.run_coroutine_threadsafe(_ask(), self._relay_loop)
            try:
                decision = fut.result(timeout=self._timeout)
            except ConnectionError as exc:
                # The connection it went out on is gone. The Run goes on, so wait (within the CLI's hook timeout) for
                # the control host to come back and send the Run again, then ask there.
                with self._changed:
                    back = self._changed.wait_for(lambda g=generation: self._generation != g,
                                                  timeout=max(0.0, deadline - time.monotonic()))
                if back:
                    continue
                return PermissionDecision(
                    action="block",
                    reason=f"hub permission relay failed: {exc}; the control host did not reconnect within "
                           f"{self._reattach:g}s")
            except Exception as exc:  # noqa: BLE001
                fut.cancel()
                return PermissionDecision(action="block", reason=f"hub permission relay failed: {exc}")
            return PermissionDecision(action=decision.action, reason=decision.reason,
                                      request_id=call.call_id if decision.action == "defer" else None)


class _NodeRunCapabilities:
    def __init__(
        self,
        *,
        permissions: PermissionPort,
        interrupted: threading.Event,
        memory: MemoryPort | None = None,
    ) -> None:
        self._permissions = permissions
        self._interrupted = interrupted
        self._memory: MemoryPort = memory or _NoopMemory()
        self._timers: TimerPort = _NoopTimers()

    @property
    def memory(self) -> MemoryPort:
        return self._memory

    @property
    def timers(self) -> TimerPort:
        return self._timers

    @property
    def permissions(self) -> PermissionPort:
        return self._permissions

    def poll_folded_events(self) -> list[Event]:
        return []

    def is_interrupted(self) -> bool:
        return self._interrupted.is_set()

    def forward_to_inbox(
        self,
        target_inbox: str,
        text: str,
        *,
        title: str = "",
        tags: Sequence[str] = (),
        target_agent: str | None = None,
        return_to: str | None = None,
        continues: str | None = None,
        approved_request_id: str | None = None,
    ) -> Event:
        raise ForwardRefused("autonomous node does not forward inboxes directly; return to hub", action="block")


class _RunTimedOut(Exception):
    # The Run reached req.timeout_seconds; an executor's own TimeoutError is a failure with its own cause.
    pass


@dataclass(slots=True)
class _ActiveAutonomousRun:
    future: asyncio.Future[RunResult]
    interrupted: threading.Event
    permissions: _RelayPermissionProxy
    cancel_fn: Callable[[], None] | None = None
    task: asyncio.Task[None] | None = None
    started: bool = False

    def cancel(self) -> None:
        if not self.interrupted.is_set():
            self.interrupted.set()
            cancel = self.cancel_fn
            if cancel is not None:
                cancel()


class AutonomousNodeDaemon:
    def __init__(
        self,
        *,
        runner_id: str,
        max_concurrent: int,
        executors_by_project: Mapping[str, Mapping[str, ExecutorPort]],
        namespaces: Sequence[str] = ("hb",),
        worktree_backend: WorktreeBackendKind = "git",
        interactive_surface: InteractiveSurfaceKind = "none",
        labels: Mapping[str, str] | None = None,
        state_dir: Path | None = None,
        workspace_free: frozenset[str] = frozenset(),
        memory_by_project: Mapping[str, MemoryPort] | None = None,
        reclaim_handler: ReclaimHandler | None = None,
        permission_timeout_seconds: float = 30.0,
        adopt_delivery: DeliveryAdopter | None = None,
    ) -> None:
        if max_concurrent < 1:
            raise ValueError("max_concurrent must be >= 1")
        self._runner_id = runner_id
        self._max_concurrent = max_concurrent
        self._executors: dict[str, dict[str, ExecutorPort]] = {
            pk: dict(ex_map) for pk, ex_map in executors_by_project.items()
        }
        self._namespaces = tuple(namespaces)
        self._worktree_backend: WorktreeBackendKind = worktree_backend
        self._interactive_surface: InteractiveSurfaceKind = interactive_surface
        self._labels = {"node_mode": "autonomous", **(dict(labels) if labels else {})}
        self._workspace_free = workspace_free
        self._memory_by_project = dict(memory_by_project) if memory_by_project else {}
        self._reclaim_handler = reclaim_handler
        self._adopt_delivery = adopt_delivery
        self._permission_timeout = permission_timeout_seconds
        self._worktrees = AutonomousWorktreeRegistry(
            db_path=(state_dir / "autonomous_workspaces.db") if state_dir is not None else None
        )
        self._busy_workspaces: set[tuple[str, str, str, str]] = set()
        self._workspace_readers: Counter[tuple[str, str, str, str]] = Counter()
        self._active_slots = 0
        self._active_runs: dict[str, _ActiveAutonomousRun] = {}
        self._completed_runs: dict[str, RunResult] = {}
        self._run_identities: dict[str, RunIdentity] = {}
        self._draining = False

    def try_drain(self) -> bool:
        # Idle, the node takes no new Run until resume_accepting(): it is about to restart onto new code. Both run on
        # the relay's event loop, so no Run can be accepted between the check and the flag.
        if self._active_runs or self._active_slots:
            return False
        self._draining = True
        return True

    def resume_accepting(self) -> None:
        self._draining = False

    @property
    def worktrees(self) -> AutonomousWorktreeRegistry:
        return self._worktrees

    def close(self) -> None:
        self._worktrees.close()

    def reconfigure_from(self, next_node: AutonomousNodeDaemon) -> None:
        # Each active run has already captured its executor. Keep its lease, result and cancellation state.
        if self._runner_id != next_node._runner_id:
            raise ValueError("changing host runner_id requires a restart")
        self._reclaim_handler = next_node._reclaim_handler
        self._adopt_delivery = next_node._adopt_delivery
        self._executors = next_node._executors
        self._max_concurrent = next_node._max_concurrent
        self._interactive_surface = next_node._interactive_surface
        self._worktree_backend = next_node._worktree_backend
        self._workspace_free = next_node._workspace_free
        self._memory_by_project = next_node._memory_by_project

    def _executor_capabilities(self) -> tuple[ExecutorCapability, ...]:
        names: set[str] = set()
        for ex_map in self._executors.values():
            names.update(ex_map.keys())
        return tuple(
            ExecutorCapability(
                executor_id=name,
                driver="custom",
                supports_resume=True,
                supports_stream_json=False,
                interactive_surface=self._interactive_surface,
                tool_authorization=True,
                autonomous=True,
            )
            for name in sorted(names)
        )

    def capabilities_sync(self) -> RunnerCapabilities:
        avail = 0 if self._draining else max(0, self._max_concurrent - self._active_slots)
        return RunnerCapabilities(
            runner_id=self._runner_id,
            namespaces=self._namespaces,
            projects=tuple(sorted(self._executors.keys())),
            worktree_backend=self._worktree_backend,
            interactive_surface=self._interactive_surface,
            executors=self._executor_capabilities(),
            slots=SlotSnapshot(
                max_concurrent=self._max_concurrent,
                active_runs=self._active_slots,
                available=avail,
            ),
            labels=dict(self._labels),
            keeps_runs=True,
        )

    def knows_run(self, run_id: str) -> bool:
        return run_id in self._active_runs or run_id in self._completed_runs

    def query_run(self, run_id: str, *, caller_id: str = "hibernaut") -> RunResult | None:
        known = self._run_identities.get(run_id)
        if known is not None:
            return self._completed_runs.get(run_id) if known[0] == caller_id else None
        receipt = self._worktrees.receipt(run_id)
        return receipt[1] if receipt and receipt[0][0] == caller_id else None

    async def interrupt(self, req: InterruptRequest, *, caller_id: str = "hibernaut") -> InterruptResult:
        known = self._run_identities.get(req.run_id)
        if known is None or known[0] != caller_id:
            return InterruptResult(run_id=req.run_id, accepted=False, state="not_found")
        active = self._active_runs.get(req.run_id)
        if active is not None:
            active.cancel()
            return InterruptResult(run_id=req.run_id, accepted=True, state="cancelling")
        if req.run_id in self._completed_runs:
            return InterruptResult(run_id=req.run_id, accepted=False, state="already_finished")
        return InterruptResult(run_id=req.run_id, accepted=False, state="not_found")

    async def stop_runs(self) -> None:
        # The node is stopping: Runs no longer end with their connection, so they are interrupted here and recorded.
        # A task cancelled before its first step would skip drive()'s cleanup: the slot and the waiters' answer.
        while any(not active.started for active in self._active_runs.values()):
            await asyncio.sleep(0)
        tasks = [active.task for active in self._active_runs.values() if active.task is not None]
        for task in tasks:
            task.cancel()
        if tasks:
            await asyncio.wait(tasks)

    async def reclaim_workspace(self, req: ReclaimRequest, *, caller_id: str = "hibernaut") -> ReclaimResult:
        key = (req.namespace, req.project_key, req.owner_scope, req.work_key)
        logging.getLogger(__name__).info("workspace reclaim requested key=%s", key)
        if key in self._busy_workspaces or self._workspace_readers[key]:
            return ReclaimResult(reclaimed=False, status="blocked", reason="workspace is in use", blockers=("run_active",))
        self._busy_workspaces.add(key)

        async def reclaim() -> ReclaimResult:
            try:
                result = (await asyncio.to_thread(self._reclaim_handler, req, self._worktrees.contains(key)) if self._reclaim_handler is not None
                          else ReclaimResult(reclaimed=False, status="error", reason="no workspace manager registered"))
                if result.reclaimed or result.status == "not_found":
                    self._worktrees.remove(namespace=req.namespace, project_key=req.project_key,
                                           owner_scope=req.owner_scope, work_key=req.work_key)
                return result
            except Exception as exc:
                return ReclaimResult(reclaimed=False, status="error", reason=str(exc))
            finally:
                self._busy_workspaces.remove(key)

        # The physical reclaim continues if its RPC disconnects. Only its completion releases the workspace.
        return await asyncio.shield(reclaim())

    async def run(
        self,
        req: RunRequest,
        *,
        caller_id: str = "hibernaut",
        authorizer: ToolAuthorizer | None = None,
    ) -> RunResult:
        started_at = utc_now_iso()
        started_mono = time.monotonic()
        ident = run_identity(req, caller_id)

        if req.run_id in self._completed_runs:
            if self._run_identities.get(req.run_id) != ident:
                return self._refused(req, started_at, started_mono, "run_id reused with different request")
            return self._completed_runs[req.run_id]

        if req.run_id in self._active_runs:
            if self._run_identities.get(req.run_id) != ident:
                return self._refused(req, started_at, started_mono, "run_id reused with different request")
            joined = self._active_runs[req.run_id]
            if authorizer is not None:
                joined.permissions.attach(authorizer)
            return await asyncio.shield(joined.future)

        receipt = self._worktrees.receipt(req.run_id)
        if receipt is not None:
            if receipt[0] != ident:
                return self._refused(req, started_at, started_mono, "run_id reused with different request")
            return receipt[1]

        if not req.autonomous:
            return self._refused(req, started_at, started_mono, "autonomous node only accepts autonomous=True requests")
        if req.namespace not in self._namespaces:
            return self._refused(req, started_at, started_mono, f"unknown namespace {req.namespace!r}")
        proj_execs = self._executors.get(req.project_key)
        if proj_execs is None or req.executor_id not in proj_execs:
            return self._refused(
                req,
                started_at,
                started_mono,
                f"executor {req.executor_id!r} not configured for project {req.project_key!r}",
            )
        key = (req.namespace, req.project_key, req.owner_scope, req.work_key)
        if req.readonly != (req.executor_id in self._workspace_free):
            return self._refused(req, started_at, started_mono, "workspace lease policy differs from node configuration")
        if not req.readonly and (key in self._busy_workspaces or self._workspace_readers[key]):
            return self._refused(req, started_at, started_mono, f"workspace_busy: {req.work_key}", error_kind="rate_limit")
        if self._active_slots >= self._max_concurrent:
            return self._refused(req, started_at, started_mono, "slots_full", error_kind="rate_limit")
        if self._draining:
            return self._refused(req, started_at, started_mono, "slots_full: restarting onto new code",
                                 error_kind="rate_limit")

        env_raw = req.metadata.get(AUTONOMOUS_ENVELOPE_KEY)
        if not isinstance(env_raw, Mapping):
            return self._refused(req, started_at, started_mono, "missing autonomous_envelope in metadata")
        try:
            events, session, work_key = unpack_envelope(cast(Mapping[str, Any], env_raw))
            delivery = envelope_delivery(cast(Mapping[str, Any], env_raw))
        except (KeyError, TypeError, ValueError) as exc:
            return self._refused(req, started_at, started_mono, f"invalid autonomous_envelope: {exc}")

        if work_key != req.work_key or any(e.inbox_id != req.owner_scope for e in events) or (
            session is not None and (session.inbox_id != req.owner_scope or session.work_key != work_key)
        ):
            return self._refused(req, started_at, started_mono, "envelope does not match routed workspace")

        executor = proj_execs[req.executor_id]
        if delivery != "node" and self._adopt_delivery is not None:
            try:
                executor = self._adopt_delivery(req.project_key, executor, delivery)
            except ValueError as exc:
                return self._refused(req, started_at, started_mono,
                                     f"cannot deliver by the control host's settings ({exc}); update this node")
        # Keep an attached worktree alive for readers. Independent snapshots never touch this lease.
        reads_workspace = False
        if req.readonly and isinstance(executor, WorkspaceRoute) and executor.reads_workspace(events):
            if executor.work_key_for(events, session) != work_key:
                return self._refused(req, started_at, started_mono, "reader does not own the routed workspace key")
            if key in self._busy_workspaces:
                return self._refused(req, started_at, started_mono, f"workspace_busy: {work_key}", error_kind="rate_limit")
            reads_workspace = True
        relay_loop = asyncio.get_running_loop()
        interrupted = threading.Event()
        fut: asyncio.Future[RunResult] = relay_loop.create_future()
        perm_proxy = _RelayPermissionProxy(
            run_id=req.run_id,
            authorizer=authorizer,
            relay_loop=relay_loop,
            timeout_seconds=self._permission_timeout,
        )
        active = _ActiveAutonomousRun(future=fut, interrupted=interrupted, permissions=perm_proxy)
        if not req.readonly:
            self._worktrees.register(
                namespace=req.namespace,
                project_key=req.project_key,
                owner_scope=req.owner_scope,
                work_key=work_key,
            )
        # A crash during execution leaves an uncertain receipt. Even a repeated submit must not launch again.
        self._worktrees.save_receipt(ident, RunResult(run_id=req.run_id, runner_id=self._runner_id, status="failed",
            executor_id=req.executor_id, started_at=started_at, ended_at=started_at, duration_ms=0,
            error_summary="node stopped before recording completion; inspect workspace before retrying"))
        if not req.readonly:
            self._busy_workspaces.add(key)
            logging.getLogger(__name__).info("workspace_lease acquired run=%s key=%s", req.run_id, key)
        elif reads_workspace:
            self._workspace_readers[key] += 1
        self._active_runs[req.run_id] = active
        self._run_identities[req.run_id] = ident
        self._active_slots += 1

        caps: RunCapabilities = _NodeRunCapabilities(
            permissions=perm_proxy,
            interrupted=interrupted,
            memory=self._memory_by_project.get(req.project_key),
        )

        async def drive() -> None:
            active.started = True
            async def _execute() -> RunOutcome:
                notice_run_id.set(req.run_id)
                loop = asyncio.get_running_loop()
                task = asyncio.create_task(executor.execute(events, session, caps))
                def cancel() -> None:
                    loop.call_soon_threadsafe(task.cancel)

                active.cancel_fn = cancel
                try:
                    if interrupted.is_set():
                        task.cancel()
                    done, _ = await asyncio.wait({task}, timeout=req.timeout_seconds)
                    if done:
                        return task.result()
                    # Interrupted before cancelled: work the executor runs in threads (a delivery's checks) stops
                    # at its next check of caps.is_interrupted instead of holding the slot past the limit.
                    interrupted.set()
                    task.cancel()
                    with contextlib.suppress(asyncio.CancelledError, Exception):
                        await task
                    raise _RunTimedOut
                finally:
                    active.cancel_fn = None

            def _run_in_thread() -> RunOutcome:
                return asyncio.run(_execute())

            result: RunResult
            worker = relay_loop.run_in_executor(None, _run_in_thread)
            try:
                outcome = await asyncio.shield(worker)
                duration_ms = max(0, int((time.monotonic() - started_mono) * 1000))
                result = RunResult(
                    run_id=req.run_id,
                    runner_id=self._runner_id,
                    status="succeeded",
                    executor_id=req.executor_id,
                    started_at=started_at,
                    ended_at=utc_now_iso(),
                    duration_ms=duration_ms,
                    structured_output={AUTONOMOUS_OUTCOME_KEY: serialize_outcome(outcome)},
                )
            except asyncio.CancelledError:
                # Only stop_runs() cancels drive() (the node is stopping). Drain the executor before freeing the slot.
                active.cancel()
                while not worker.done():
                    try:
                        await asyncio.wait({worker})
                    except asyncio.CancelledError:
                        continue
                if not worker.cancelled():
                    worker.exception()
                duration_ms = max(0, int((time.monotonic() - started_mono) * 1000))
                result = RunResult(
                    run_id=req.run_id,
                    runner_id=self._runner_id,
                    status="interrupted",
                    executor_id=req.executor_id,
                    started_at=started_at,
                    ended_at=utc_now_iso(),
                    duration_ms=duration_ms,
                    error_summary="autonomous run interrupted",
                )
            except _RunTimedOut:
                duration_ms = max(0, int((time.monotonic() - started_mono) * 1000))
                result = RunResult(
                    run_id=req.run_id,
                    runner_id=self._runner_id,
                    status="timed_out",
                    executor_id=req.executor_id,
                    started_at=started_at,
                    ended_at=utc_now_iso(),
                    duration_ms=duration_ms,
                    error_kind="timeout",
                    error_summary=f"autonomous run timed out after {req.timeout_seconds}s",
                )
            except Exception as exc:  # noqa: BLE001
                duration_ms = max(0, int((time.monotonic() - started_mono) * 1000))
                result = RunResult(
                    run_id=req.run_id,
                    runner_id=self._runner_id,
                    status="failed",
                    executor_id=req.executor_id,
                    started_at=started_at,
                    ended_at=utc_now_iso(),
                    duration_ms=duration_ms,
                    error_kind="crash",
                    error_summary=f"{type(exc).__name__}: {exc}",
                )
            finally:
                # N1-A: Always release the node slot immediately on Emit, Suspend, Silent, or failure.
                self._active_slots = max(0, self._active_slots - 1)
                self._active_runs.pop(req.run_id, None)
                if not req.readonly:
                    self._busy_workspaces.remove(key)
                    logging.getLogger(__name__).info("workspace_lease released run=%s key=%s", req.run_id, key)
                elif reads_workspace:
                    self._workspace_readers[key] -= 1
                    if not self._workspace_readers[key]:
                        del self._workspace_readers[key]

            self._worktrees.save_receipt(ident, result)
            self._completed_runs[req.run_id] = result
            if not fut.done():
                fut.set_result(result)

        def settled(task: asyncio.Task[None]) -> None:
            # drive() sets the result on every path; anything it raised must still answer the callers.
            if not fut.done():
                raised = None if task.cancelled() else task.exception()
                fut.set_exception(raised or RuntimeError(f"autonomous run {req.run_id} ended without a result"))

        # The Run belongs to this node, not to the connection that sent it: a caller that goes away (the control host
        # restarts or its connection drops) stops waiting, and the Run goes on. The same request sent again joins it.
        active.task = relay_loop.create_task(drive())
        active.task.add_done_callback(settled)
        return await asyncio.shield(fut)

    def _refused(self, req: RunRequest, started_at: str, started_mono: float, reason: str,
                 *, error_kind: ErrorKind = "config_error") -> RunResult:
        return RunResult(
            run_id=req.run_id,
            runner_id=self._runner_id,
            status="refused",
            executor_id=req.executor_id,
            started_at=started_at,
            ended_at=utc_now_iso(),
            duration_ms=max(0, int((time.monotonic() - started_mono) * 1000)),
            error_kind=error_kind,
            error_summary=reason,
        )
