from __future__ import annotations

import argparse
import asyncio
import functools
import itertools
import logging
import os
import signal
import ssl
import sys
import threading
from collections import deque
from collections.abc import AsyncGenerator, Callable, Collection, Iterable, Mapping, MutableMapping
from contextlib import AbstractAsyncContextManager, asynccontextmanager, nullcontext
from dataclasses import dataclass, field, replace
from http.server import BaseHTTPRequestHandler, HTTPServer
from datetime import UTC, datetime
from pathlib import Path
from typing import Any
from urllib.parse import urlparse

from agent_runtime import __version__
from agent_runtime.adapters.channels import (
    ConsoleChannelAdapter,
    DriveAttachmentStore,
    DriveClientProtocol,
    DriveResultWriter,
    DriveTaskPoller,
    FileOutboxChannel,
    ListenerHandover,
    MCPServerAdapter,
    ProxiedDriveClient,
    WebhookHTTPServer,
    local_events_url,
)
from agent_runtime.adapters.channels.channels import webhook_request_handler
from agent_runtime.adapters.channels.ingress import GroupEntrances, event_origin_for
from agent_runtime.adapters.channels.switchboard_bridge import (
    SWITCHBOARD_SOURCE_PREFIX,
    SwitchboardChannelAdapter,
    SwitchboardInboundBridge,
)
from agent_runtime.adapters.channels.switchboard_relay import SwitchboardBus, SwitchboardRelayLink
from agent_runtime.adapters.collaboration_bridge import (
    ChiefOfStaffInboxSink,
    CollaborationControlPlane,
    CollaborationRuntime,
    ProjectCloseoutCoordinator,
    TaskboardFollowUpSink,
)
from agent_runtime.adapters.delivery import DeliveryConfig, DeliveryRecord, PRDelivery, merged_head
from agent_runtime.adapters.executor_cli import (
    CODE_REVIEWER_ROLE,
    DEFAULT_CLI_TEMPLATES,
    STEWARD_ROLE,
    CLIReviewer,
    CoderReviewerExecutor,
    LocalCLIExecutor,
    OrcaWorktreeManager,
    Reviewer,
    SDEExecutor,
    StewardExecutor,
)
from agent_runtime.adapters.executor_cli.approval_pr import ApprovalPR, check_approval_pr, question_pr
from agent_runtime.adapters.executor_cli.process import task_work_key
from agent_runtime.adapters.executor_cli.memory_access import MemoryAccess, channel_path
from agent_runtime.adapters.executor_cli.orca import (
    OrcaCommandTerminal,
    OrcaVisibleRunner,
    TerminalUnavailable,
    default_transcript_roots,
)
from agent_runtime.adapters.executor_cli.attempt_notes import AttemptNotes
from agent_runtime.adapters.executor_cli.orca_bot import OrcaBotExecutor, OrcaBotSpec, OrcaCLIMailbox
from agent_runtime.adapters.executor_cli.steward import GlobalScope, GroupRoster
from agent_runtime.adapters.executor_cli.look_around_report import LookAroundReporter
from agent_runtime.adapters.executor_cli.look_around_followups import FailedRun, FollowupProject, LookAroundFollowups
from agent_runtime.adapters.executor_cli.look_around_triage import LookAroundTriage
from agent_runtime.adapters.executor_cli.node_reclaim import (
    DEFAULT_RETRY_SECONDS as NODE_RECLAIM_RETRY_SECONDS,
    NodeReclaimTarget,
    NodeWorkspaceReclaimer,
)
from agent_runtime.adapters.executor_cli.reviewer_pool import ReviewerPool, SwitchNotice
from agent_runtime.adapters.executor_cli.reclaim_sweep import (
    DEFAULT_SWEEP_INTERVAL_SECONDS,
    SweepTarget,
    WorktreeReclaimSweeper,
)
from agent_runtime.adapters.executor_cli.worktree import ReclaimResult, task_worktree_refusal
from agent_runtime.adapters.storage_sqlite.node_workspaces import SQLiteNodeWorkspaceStore
from agent_runtime.adapters.storage_sqlite.workspaces import WorkspaceRecord
from agent_runtime.adapters.executor_cli.peer import DeveloperPeerResolver, registry_dirs
from agent_runtime.adapters.executor_cli.claude_code import ClaudeCodeError
from agent_runtime.adapters.executor_cli.peer_handoff import PeerHandoff, require_receiver
from agent_runtime.adapters.storage_sqlite.peer_mailbox import SQLitePeerMailbox
from agent_runtime.adapters.executor_whitebox import (
    LLMBackend,
    RuleBasedDemoLLM,
    WhiteboxExecutor,
)
from agent_runtime.adapters.autonomous_bridge import PreviousOwner, receipt_hold
from agent_runtime.adapters.autonomous_reclaim import ManagedNodeWorkspaces
from agent_runtime.adapters.autonomous_protocol import WorkspaceRoute
from agent_runtime.adapters.autonomous_node import AutonomousNodeDaemon
from agent_runtime.adapters.memory_bridge import (
    DEFAULT_GC_INTERVAL_SECONDS,
    MemoryControlPlane,
    MemoryGarbageCollector,
    ScopedMemoryHTTPServer,
)
from agent_runtime.adapters.memory_fs import ExpertMount, GovernedMemoryHub, WorkspacePartitionRegistry, check_inbox_id
from agent_runtime.adapters.memory_fs.tidy import MemoryTidy
from agent_runtime.adapters.permissions import AutoModePermissionAdapter, CredentialProxyClient, read_private_token
from agent_runtime.adapters.permissions.security import PermissionTable, PermissionTier
from agent_runtime.adapters.storage_sqlite.terminals import SQLiteTerminalBindingStore
from agent_runtime.adapters.storage_sqlite.open_runs import SQLiteOpenRunStore
from agent_runtime.adapters.storage_sqlite import (
    SQLiteAttemptStore,
    SQLiteDatabase,
    SQLiteDeliveryStore,
    SQLiteWorkUsage,
    SQLiteInboxAdapter,
    SQLiteLeaseLockAdapter,
    SQLiteMemoryGrantStore,
    SQLiteOutboxAdapter,
    SQLiteReviewerStore,
    SQLiteSessionStoreAdapter,
    SQLiteTimerAdapter,
    SQLiteTaskMetadataStore,
    SQLiteWorkspaceStore,
)
from agent_runtime.app.node_executors import node_project_executors
from agent_runtime.app.bootstrap import (
    RunnerHandle,
    open_collaboration,
    open_collaboration_hub,
    open_memory_http,
    open_memory_hub,
    open_runner,
)
from agent_runtime.app.concurrency import (
    ConcurrencyLimiter,
    ConcurrencyLimits,
    ExecutorQuotaHold,
    LimitKeyResolver,
    LimitKeys,
    LimitRoute,
)
from agent_runtime.app.config import (
    CollaborationHubConfig,
    CollaborationTaskboardConfig,
    HibernautConfig,
    MemoryHTTPConfig,
    ProjectConfig,
    RepoToolsConfig,
    RoleConfig,
    RunnerLinkConfig,
    SwitchboardLinkConfig,
    config_changes,
    load_config,
    next_digest_at,
    remote_agent_limits,
    remote_executors,
)
from agent_runtime.app.projects import (
    AmbiguousProjectMatch,
    ProjectRouter,
    InboxRefused,
    MissingWorkdirHold,
    UnmatchedProjectHold,
    WorkdirBinding,
    build_global_manifest,
    build_routing_manifest,
    build_system_manifest,
    project_memory_key,
)
from agent_runtime.app.reload import ReloadStatus
from agent_runtime.app.ops_tools import DokployProxyClient, DokployTools
from agent_runtime.app.release_tools import ReleaseTagTools
from agent_runtime.app.repo_tools import DriveSources, RepoCreator
from agent_runtime.app.system_tools import RuntimeStatus, SystemToolbox
from agent_runtime.core.models import REJECTION_SOURCE, Event, InboxRoute, NewEventPolicy, SessionRef, resolve_agent_id
from agent_runtime.core.ports import ChannelPort, ExecutorPort, OutboxPort, PermissionPort, RunCapabilities
from agent_runtime.engine import (
    AgentWorker,
    EventHandler,
    OutboxDispatcher,
    RunReport,
    TimerScheduler,
)
from agent_runtime.engine.handler import IntakeRefused
from agent_runtime.engine.intake import INTAKE_KEYS, admit, for_triage, open_tasks, task_inbox
from agent_runtime.engine.worker import ExecutorFailed, dispatcher_question
from agent_runtime.adapters.executor_cli.sde import SDE_ROLE, approval_question, stoppable_approval
from agent_runtime.adapters.executor_cli.role_executor import RoleExecutor
from agent_runtime.adapters.executor_cli.declarative import LoadedDeclarative, load_declarative
from agent_runtime.adapters.executor_cli.declarative_executor import (
    DeclarativeAgentExecutor,
    DeclarativeServices,
)
from agent_runtime.adapters.executor_cli.toolsets import (
    ToolsetValidationContext,
    validate_toolset_requirements,
)
from agent_runtime.adapters.ledger_bridge import RunLedger
from agent_runtime.adapters.storage_sqlite.ops_status import RunSummary, SQLiteOpsStatus
from agent_runtime.app.node_update import (
    NodeSeen,
    WithNodeVersions,
    checkout_root,
    commits_behind,
    host_labels,
    node_versions,
    running_commit,
)
from collaboration import CloseoutCoordinator, NotificationPolicyEngine
from memory_hub import MemoryHubConfig
from switchboard.ports import AuditSinkPort
from switchboard.app import EnvCredentialBroker, Switchboard, build_switchboard
from switchboard.config import load_config as load_switchboard_config

SWITCHBOARD_SECRET_PREFIX = "SWITCHBOARD_"
SWITCHBOARD_RELAY_TOKEN_ENV = "SWITCHBOARD_RELAY_TOKEN"
SWITCHBOARD_MCP_TOKEN_ENV = "SWITCHBOARD_MCP_TOKEN"
_LOOPBACK_HOSTS = frozenset({"localhost", "127.0.0.1", "::1"})

# in_process: the whole Switchboard runs here. relay (Stage B): a link to a remote hub.
SwitchboardHandle = Switchboard | SwitchboardRelayLink

# Lease holders must differ across pools: a config reload runs the old pool's last Runs beside the new pool.
_POOL_IDS = itertools.count(1)


class AsyncWorkerPool:
    def __init__(
        self,
        *,
        worker_factory: Callable[[str, str], AgentWorker],
        max_concurrency: int = 4,
        on_run_reports: Callable[[list[RunReport]], None] | None = None,
        on_inbox_failed: Callable[[str], None] | None = None,
        pending_inboxes: Callable[[], Iterable[str]] | None = None,
        limits: ConcurrencyLimits | None = None,
        limit_keys: Callable[[str], LimitKeys] | None = None,
        limiter: ConcurrencyLimiter | None = None,
    ) -> None:
        # max_concurrency: the slots of this host ([runner.local] max_concurrent). Workers start per admitted inbox, so
        # Runs on relay nodes are not held back by them.
        if max_concurrency < 1:
            raise ValueError("max_concurrency must be >= 1")
        self._worker_factory = worker_factory
        self._limiter = limiter if limiter is not None else ConcurrencyLimiter(max_concurrency, limits)
        self._limit_keys = limit_keys
        self._on_run_reports = on_run_reports
        self._on_inbox_failed = on_inbox_failed
        self._pending_inboxes = pending_inboxes
        # Inboxes waiting to run, oldest first; one whose quota is full stays in place while later ones pass it.
        self._queue: deque[str] = deque()
        self._queued: set[str] = set()
        # Each queued inbox's place in line and the keys it was last refused with are kept by the limiter.
        self._tasks: dict[asyncio.Task[None], int] = {}
        # Worker tasks that have not taken their first step: cancelled then, they never release their slot themselves.
        self._unstarted: set[asyncio.Task[None]] = set()
        self._failure: BaseException | None = None
        # Set on every change that can make a queued inbox runnable or end a worker loop.
        self._changed = asyncio.Event()
        self._active: dict[str, AgentWorker] = {}
        self._requeue: set[str] = set()
        self._deferred: set[str] = set()
        self._idle_event = asyncio.Event()
        self._idle_event.set()
        self._loop: asyncio.AbstractEventLoop | None = None
        self._pool_id = f"pool-{next(_POOL_IDS)}"
        self._handoff: Callable[[str], None] | None = None
        self.reports: list[RunReport] = []

    @property
    def limiter(self) -> ConcurrencyLimiter:
        return self._limiter

    def bind(self, loop: asyncio.AbstractEventLoop) -> None:
        # Bind before ingress can reach the pool, so wakes from HTTP threads are marshalled from the first request.
        self._loop = loop

    def wake(self, inbox_id: str) -> None:
        # HTTP webhook threads call wake() off-loop; marshal safely onto the event loop.
        try:
            running = asyncio.get_running_loop()
        except RuntimeError:
            running = None
        if self._loop is not None and running is not self._loop and not self._loop.is_closed():
            self._loop.call_soon_threadsafe(self._wake_on_loop, inbox_id)
            return
        self._wake_on_loop(inbox_id)

    def _wake_on_loop(self, inbox_id: str) -> None:
        if self._handoff is not None:
            self._handoff(inbox_id)
            return
        active_worker = self._active.get(inbox_id)
        if active_worker is not None:
            active_worker.notify_new_event(inbox_id)
            self._requeue.add(inbox_id)
            return
        self._limiter.enqueue(inbox_id)
        self._changed.set()
        if inbox_id in self._queued:
            return
        self._queued.add(inbox_id)
        self._idle_event.clear()
        self._queue.append(inbox_id)

    def defer(self, inbox_id: str) -> None:
        # The inbox's worker left events behind for want of an executor slot: queue it again once this dispatch ends.
        if inbox_id in self._active:
            self._deferred.add(inbox_id)

    def _claim_ready(self) -> str | None:
        # The first queued inbox with quota in every dimension. Never waits, so a full quota holds up only its own
        # inboxes and occupies no worker.
        for inbox_id in () if self._limiter.saturated() else tuple(self._queue):
            if self._limiter.still_refused(inbox_id):
                continue
            # Refused keys only rule an inbox out; it is admitted on fresh ones. Another thread may have stored a
            # change (an event replayed for another executor) whose wake has not reached the loop yet.
            keys = self._limit_keys(inbox_id) if self._limit_keys is not None else LimitKeys()
            if self._limiter.try_acquire(inbox_id, project_key=keys.project, executor_key=keys.executor,
                                         agent_key=keys.agent, remote=keys.remote):
                self._queue.remove(inbox_id)
                self._queued.discard(inbox_id)
                return inbox_id
        # Every queued inbox now has its keys: a free local slot nobody here can take goes to a fallen-back Run.
        self._limiter.settle()
        return None

    def retire(self, handoff: Callable[[str], None], *, interruptible: bool = True) -> None:
        # Called on the event loop when a config reload replaces this pool. Runs in progress finish with this
        # generation's executors; queued inboxes, later wakes and each inbox whose lease is released go to handoff,
        # which wakes the current pool. worker_leases keeps the two pools off the same inbox.
        self._handoff = handoff
        for worker in self._active.values():
            worker.retire(interruptible=interruptible)
        self._requeue.clear()
        self._deferred.clear()
        waiting = tuple(self._queue)
        self._queue.clear()
        self._queued.clear()
        for inbox_id in waiting:
            handoff(inbox_id)
        self._changed.set()
        if not self._active:
            self._idle_event.set()

    def drain(self) -> None:
        # Called on the event loop when the process stops: Runs in progress finish and write their results, nothing
        # new is claimed, and wakes are dropped; their events stay pending for the next process's startup scan.
        # Resumable Runs waiting on an Orca terminal are detached instead: the next process resumes them.
        waiting = tuple(self._queue)
        self.retire(lambda _inbox_id: None, interruptible=False)
        # Their place in line goes too, in one go: no later pool takes them over.
        self._limiter.dequeue(*waiting)
        for worker in self._active.values():
            worker.detach()

    def _make_worker(self, inbox_id: str, worker_id: str) -> AgentWorker:
        # Anyone who can post an event chooses its inbox_id: one that has no memory directory must not end the loop.
        try:
            return self._worker_factory(inbox_id, worker_id)
        except (ValueError, OSError) as exc:
            raise InboxRefused(inbox_id, exc) from exc

    async def _dispatch(self, stop_event: asyncio.Event) -> None:
        # One worker per admitted inbox; after a stop, what is already queued still runs.
        while self._handoff is None and (not stop_event.is_set() or self._queue or self._tasks):
            if self._failure is not None:
                raise self._failure
            inbox_id = self._claim_ready()
            if inbox_id is None:
                # No await between the scan and the wait, so no change is missed.
                self._changed.clear()
                await self._changed.wait()
                continue
            used = set(self._tasks.values())
            worker_idx = next(i for i in itertools.count() if i not in used)
            # Registered as active before any await, so a wake arriving meanwhile reaches this worker.
            worker: AgentWorker | InboxRefused | ExecutorFailed
            try:
                worker = self._make_worker(inbox_id, f"{self._pool_id}-worker-{worker_idx}")
            except (InboxRefused, ExecutorFailed) as exc:
                # Reported by the worker task like a failure of the Run itself.
                worker = exc
            except BaseException:
                self._finish(inbox_id, settled=False)
                raise
            if isinstance(worker, AgentWorker):
                self._active[inbox_id] = worker
            task = asyncio.create_task(self._run_inbox(inbox_id, worker))
            self._unstarted.add(task)
            self._tasks[task] = worker_idx
            task.add_done_callback(functools.partial(self._worker_done, inbox_id))
            # Let the worker start before the next admission, so a failure there finds no Run that never began.
            await asyncio.sleep(0)
        # Retired or stopped: Runs in progress finish with this generation's executors.
        while self._tasks:
            if self._failure is not None:
                raise self._failure
            await asyncio.wait(tuple(self._tasks), return_when=asyncio.FIRST_COMPLETED)
        if self._failure is not None:
            raise self._failure

    def _worker_done(self, inbox_id: str, task: asyncio.Task[None]) -> None:
        self._tasks.pop(task, None)
        if task in self._unstarted:
            # Cancelled before its first step: its finally never ran.
            self._unstarted.discard(task)
            self._finish(inbox_id, settled=False)
        if not task.cancelled() and task.exception() is not None and self._failure is None:
            self._failure = task.exception()
        self._changed.set()

    async def _run_inbox(self, inbox_id: str, worker: AgentWorker | InboxRefused | ExecutorFailed) -> None:
        if (current := asyncio.current_task()) is not None:
            self._unstarted.discard(current)
        settled = False
        try:
            if not isinstance(worker, AgentWorker):
                raise worker
            batch_reports = await worker.process_inbox(inbox_id)
            settled = True
            self.reports.extend(batch_reports)
            if batch_reports and self._on_run_reports is not None:
                try:
                    await asyncio.to_thread(self._on_run_reports, batch_reports)
                except Exception:  # noqa: BLE001
                    logging.getLogger(__name__).exception(
                        "Post-run callback failed for inbox %s",
                        inbox_id,
                    )
        except InboxRefused as exc:
            logging.getLogger(__name__).warning("%s; its events stay pending", exc)
        except ExecutorFailed as exc:
            settled = exc.batch_settled
            logging.getLogger(__name__).exception(
                "Executor failed for inbox %s; batch remains pending",
                inbox_id,
            )
            if self._on_inbox_failed is not None:
                try:
                    await asyncio.to_thread(self._on_inbox_failed, inbox_id)
                except Exception:  # noqa: BLE001
                    logging.getLogger(__name__).exception(
                        "Failure callback failed for inbox %s",
                        inbox_id,
                    )
        finally:
            self._finish(inbox_id, settled=settled)

    def _finish(self, inbox_id: str, *, settled: bool) -> None:
        self._active.pop(inbox_id, None)
        self._limiter.release(inbox_id)
        self._changed.set()
        # A batch that failed but stays pending (no such executor, ambiguous project) waits for the next wake:
        # requeueing it here would retry it in a loop.
        deferred = settled and inbox_id in self._deferred
        self._deferred.discard(inbox_id)
        if self._handoff is not None:
            # The lease is released now; the current pool picks up whatever arrived meanwhile.
            self._handoff(inbox_id)
            if not self._active:
                self._idle_event.set()
        elif deferred or inbox_id in self._requeue:
            self._requeue.discard(inbox_id)
            self._wake_on_loop(inbox_id)
        elif not self._queued and not self._active:
            self._idle_event.set()

    async def _notice_stop(self, stop_event: asyncio.Event) -> None:
        await stop_event.wait()
        self._changed.set()

    async def run_forever(self, stop_event: asyncio.Event) -> None:
        self._loop = asyncio.get_running_loop()
        if self._pending_inboxes is not None:
            # Events left pending by an earlier process or config generation (e.g. held for a missing project)
            # are re-matched once against this generation's rules; nothing re-polls them afterwards.
            for inbox_id in self._pending_inboxes():
                self._wake_on_loop(inbox_id)
        stop_watch = asyncio.create_task(self._notice_stop(stop_event))
        unsubscribe = self._limiter.subscribe(self._changed.set)
        try:
            await self._dispatch(stop_event)
        finally:
            unsubscribe()
            stop_watch.cancel()
            # Cancelled (a forced stop) or failed: the Runs still going are cancelled and their cleanup, which returns
            # their events to pending, finishes before this returns.
            leftovers = [task for task in self._tasks if not task.done()]
            for task in leftovers:
                task.cancel()
            if leftovers:
                await asyncio.wait(leftovers)

    async def wait_until_idle(self, timeout_seconds: float = 5.0) -> None:
        await asyncio.wait_for(self._idle_event.wait(), timeout=timeout_seconds)


class ForwardTargets:
    # What the configuration in force lets each inbox outside a project forward to. Shared by every generation: one that
    # a reload retired still runs what it started, but sends nothing to a project that was taken off the list since.
    def __init__(self, config: HibernautConfig) -> None:
        self._in_force = config

    def activate(self, config: HibernautConfig) -> None:
        self._in_force = config

    def allowed(self, inbox_id: str, own: tuple[str, ...]) -> tuple[str, ...]:
        bound = self._in_force.runtime.workdir_binding(inbox_id)
        return tuple(target for target in own if bound is not None and target in bound.forward_to)

    def has_system_tools(self, inbox_id: str) -> bool:
        bound = self._in_force.runtime.workdir_binding(inbox_id)
        return bound is not None and bound.system_tools

    def has_ops_tools(self, inbox_id: str) -> bool:
        bound = self._in_force.runtime.workdir_binding(inbox_id)
        return bound is not None and bound.ops_tools

    def repo_tools(self, inbox_id: str) -> RepoToolsConfig | None:
        config = self._in_force
        bound = config.runtime.workdir_binding(inbox_id)
        return config.repo_tools if bound is not None and bound.repo_tools else None

    def declarative_toolset(self, agent_id: str, toolset: str) -> bool:
        # Agent directories are read fresh, so editing agent.toml to drop a toolset revokes its tools even in a
        # Run that is already in progress.
        meta = self._in_force.declarative_agents.get(agent_id)
        if meta is None:
            return False
        try:
            loaded = load_declarative(meta.source)
        except ValueError:
            return False
        return toolset in loaded.toolset_names

    def declarative_repo_tools(self, agent_id: str) -> RepoToolsConfig | None:
        if not self.declarative_toolset(agent_id, "github_repo"):
            return None
        return self._in_force.repo_tools

    def toolset_validation_context(self, workspace: str) -> ToolsetValidationContext:
        config = self._in_force
        return ToolsetValidationContext(
            workspace=workspace,
            ops_dokploy_script=config.ops_tools.dokploy_script,
            repo_owner=config.repo_tools.owner,
            gdrive_proxy_url=config.gdrive.proxy_url,
            gdrive_proxy_token_file=config.gdrive.proxy_token_file,
        )


@dataclass
class AlwaysOnDaemon:
    db: SQLiteDatabase
    partitions: WorkspacePartitionRegistry
    handler: EventHandler
    scheduler: TimerScheduler
    dispatcher: OutboxDispatcher
    pool: AsyncWorkerPool
    inbox: SQLiteInboxAdapter
    timers: SQLiteTimerAdapter
    outbox: SQLiteOutboxAdapter
    lock: SQLiteLeaseLockAdapter
    sessions: SQLiteSessionStoreAdapter
    workspaces: SQLiteWorkspaceStore
    channel: ChannelPort
    gdrive_poller: DriveTaskPoller | None = None
    gdrive_result_writer: DriveResultWriter | None = None
    mcp_server: MCPServerAdapter | None = None
    switchboard_bridge: SwitchboardInboundBridge | None = None
    relay_disconnected_for: Callable[[], float | None] | None = None
    worktree_sweeper: WorktreeReclaimSweeper | None = None
    worktree_sweep_interval_seconds: float = DEFAULT_SWEEP_INTERVAL_SECONDS
    node_reclaimer: NodeWorkspaceReclaimer | None = None
    gdrive_poll_interval_seconds: float = 30.0
    ingest_only: bool = False
    open_runs: SQLiteOpenRunStore | None = None
    # Shared by every config generation, like db; closed with it.
    ledger: RunLedger | None = None
    # Likewise shared; run() and serve_configured() start it before the first Run and stop it after the last.
    runner: RunnerHandle | None = None
    activate_host_node: Callable[[], None] | None = None
    # One per process, whatever the config generation; closed, with its HTTP service, by the generation that opened it.
    memory_hub: GovernedMemoryHub | None = None
    memory_http: ScopedMemoryHTTPServer | None = None
    # Likewise one per process, with its hub server.
    collaboration: CollaborationRuntime | None = None
    memory_gc: MemoryGarbageCollector | None = None
    memory_gc_interval_seconds: float = DEFAULT_GC_INTERVAL_SECONDS
    # One per process too; a reload points it at the new configuration once that is in force.
    forward_targets: ForwardTargets | None = None
    # One per process and re-pointed likewise; served while Runs may go on. None: SDE sessions get no memory tools.
    memory_access: MemoryAccess | None = None
    reloads: ReloadStatus = field(default_factory=ReloadStatus)
    _stop_event: asyncio.Event = field(default_factory=asyncio.Event)

    def register_partition(
        self,
        inbox_id: str,
        workspace_dir: str | Path | None = None,
    ) -> None:
        self.partitions.register(inbox_id, workspace_dir=workspace_dir)

    def http_handler(self) -> type[BaseHTTPRequestHandler]:
        return webhook_request_handler(
            self.handler,
            mcp_adapter=self.mcp_server,
            relay_disconnected_for=self.relay_disconnected_for,
        )

    async def run(
        self,
        *,
        server: HTTPServer | None = None,
        stop_event: asyncio.Event | None = None,
        force_stop_event: asyncio.Event | None = None,
        timer_interval_seconds: float = 5.0,
        outbox_interval_seconds: float = 1.0,
        webhook_host: str | None = None,
        webhook_port: int | None = None,
    ) -> None:
        async with _memory_served(self.memory_access), _running_runner(self.runner):
            await self._run(
                server=server,
                stop_event=stop_event,
                force_stop_event=force_stop_event,
                timer_interval_seconds=timer_interval_seconds,
                outbox_interval_seconds=outbox_interval_seconds,
                webhook_host=webhook_host,
                webhook_port=webhook_port,
            )

    async def _run(
        self,
        *,
        server: HTTPServer | None,
        stop_event: asyncio.Event | None,
        force_stop_event: asyncio.Event | None,
        timer_interval_seconds: float,
        outbox_interval_seconds: float,
        webhook_host: str | None,
        webhook_port: int | None,
    ) -> None:
        stopper = stop_event or self._stop_event
        self.pool.bind(asyncio.get_running_loop())
        owns_server = server is None
        server_thread = None
        if server is None and webhook_host is not None and webhook_port is not None:
            server = WebhookHTTPServer((webhook_host, webhook_port), self.http_handler())
        if server is not None:
            server_thread = threading.Thread(
                target=server.serve_forever,
                kwargs={"poll_interval": 0.02},
                daemon=True,
            )
            server_thread.start()

        workers_stop = asyncio.Event()
        services_stop = asyncio.Event()
        async with asyncio.TaskGroup() as tasks:
            runs = [] if self.ingest_only else [tasks.create_task(self.pool.run_forever(workers_stop))]
            services = tasks.create_task(
                self.run_services(
                    services_stop,
                    timer_interval_seconds=timer_interval_seconds,
                    outbox_interval_seconds=outbox_interval_seconds,
                    halt=stopper,
                )
            )
            try:
                await stopper.wait()
            finally:
                # A wake that arrived before the stop has already queued its inbox: let it be admitted so it counts
                # as a Run in progress and finishes, rather than being dropped in the drain race.
                await asyncio.sleep(0)
                # Ingress and services keep running until the Runs in progress finish.
                await drain_pools([self.pool], runs, force_stop_event)
                workers_stop.set()
                if server is not None:
                    await asyncio.to_thread(server.shutdown)
                    if owns_server:
                        server.server_close()
                if server_thread is not None:
                    server_thread.join()
                services_stop.set()
                await services

    async def run_services(
        self,
        stop_event: asyncio.Event,
        *,
        timer_interval_seconds: float = 5.0,
        outbox_interval_seconds: float = 1.0,
        halt: asyncio.Event | None = None,
    ) -> None:
        # Everything but HTTP ingress and the worker pool; each loop finishes its current tick once stop_event is set.
        # halt is the process's first stop signal: the worktree sweep starts no new round from then on, while the
        # other services keep running through the drain.
        async with asyncio.TaskGroup() as tasks:
            tasks.create_task(self.scheduler.run_forever(timer_interval_seconds, stop_event))
            tasks.create_task(self.dispatcher.run_forever(outbox_interval_seconds, stop_event))
            if self.worktree_sweeper is not None:
                tasks.create_task(
                    self.worktree_sweeper.run_forever(
                        interval_seconds=self.worktree_sweep_interval_seconds,
                        stop_event=stop_event,
                        halt=halt,
                    )
                )
            if self.node_reclaimer is not None:
                tasks.create_task(
                    self.node_reclaimer.run_forever(
                        interval_seconds=NODE_RECLAIM_RETRY_SECONDS, stop_event=stop_event, halt=halt,
                    )
                )
            if self.memory_gc is not None:
                tasks.create_task(
                    self.memory_gc.run_forever(
                        interval_seconds=self.memory_gc_interval_seconds, stop_event=stop_event
                    )
                )
            if self.gdrive_poller is not None:
                tasks.create_task(
                    self.gdrive_poller.run_forever(
                        interval_seconds=self.gdrive_poll_interval_seconds,
                        stop_event=stop_event,
                    )
                )

    def close(self) -> None:
        if self.collaboration is not None:
            self.collaboration.close()
        if self.memory_http is not None:
            self.memory_http.shutdown()
        if self.memory_hub is not None:
            self.memory_hub.close()
        if self.ledger is not None:
            self.ledger.close()
        self.db.close()


@asynccontextmanager
async def _running_runner(runner: RunnerHandle | None) -> AsyncGenerator[None]:
    if runner is None:
        yield
        return
    try:
        await runner.start()
        yield
    finally:
        await runner.stop()


def _memory_served(access: MemoryAccess | None) -> AbstractAsyncContextManager[None]:
    return access.serving() if access is not None else nullcontext()


def run_ledger_path(db_path: str | Path, ledger_db_path: str | Path | None) -> Path | None:
    # An in-memory runtime database has no directory to put ledger.db in, so it runs without a ledger.
    if ledger_db_path:
        return Path(ledger_db_path).expanduser().resolve()
    if str(db_path) == ":memory:":
        return None
    return Path(db_path).expanduser().resolve().parent / "ledger.db"


async def drain_pools(
    pools: Iterable[AsyncWorkerPool],
    runs: Iterable[asyncio.Task[None]],
    force_stop: asyncio.Event | None,
) -> None:
    # First stage of a stop: no pool claims anything new while the Runs in progress (each pool's run_forever task)
    # finish. force_stop (the second signal) cancels them instead; a cancelled Run writes nothing to the Outbox and
    # its events return to pending, as on interrupt.
    for pool in pools:
        pool.drain()
    pending: set[asyncio.Future[Any]] = {task for task in runs if not task.done()}
    if not pending:
        return
    print(
        "[hibernaut] Stopping: waiting for runs in progress; ingress, Outbox delivery, timers and polling keep "
        "running. Send SIGINT or SIGTERM again to exit without waiting.",
        file=sys.stderr,
        flush=True,
    )
    forced = asyncio.ensure_future(force_stop.wait()) if force_stop is not None else None
    try:
        while pending:
            done, _ = await asyncio.wait(
                pending | ({forced} if forced is not None else set()),
                return_when=asyncio.FIRST_COMPLETED,
            )
            pending -= done
            if forced is not None and forced in done and pending:
                print(
                    "[hibernaut] Second stop signal: cancelling runs in progress; their events stay pending.",
                    file=sys.stderr,
                    flush=True,
                )
                for task in pending:
                    task.cancel()
                await asyncio.wait(pending)
                return
    finally:
        if forced is not None:
            forced.cancel()


def startup_inboxes(inbox: SQLiteInboxAdapter, open_runs: SQLiteOpenRunStore | None) -> Callable[[], list[str]]:
    def scan() -> list[str]:
        ids = inbox.pending_inbox_ids()
        return [*ids, *(i for i in (open_runs.inbox_ids() if open_runs is not None else []) if i not in ids)]
    return scan


def worktree_reclaimer(
    manager: OrcaWorktreeManager,
    *,
    outbox: OutboxPort,
    inbox_id: str,
    delivery: DeliveryConfig | None,
    deliveries: SQLiteDeliveryStore,
    node_reclaim: NodeWorkspaceReclaimer | None = None,
) -> Callable[[str], ReclaimResult]:
    # A task whose delivery merged its PR loses its local branch with the worktree (delivery.delete_branch). The
    # worker calls it once the task's last session in the inbox closed (stopped, closed, withdrawn): its worktree on a
    # writable node goes too, whatever the local gates decide, since the node hands back what only it had.
    def reclaim(work_key: str) -> ReclaimResult:
        key = manager.workspace_key(inbox_id, work_key)
        head = merged_head(delivery, deliveries, key)
        try:
            return manager.reclaim(work_key, notify_outbox=outbox, inbox_id=inbox_id, merged_head=head)
        finally:
            if node_reclaim is not None:
                node_reclaim.request(key, owner_scope=inbox_id, cause=f"the task's sessions in {inbox_id} closed")

    return reclaim


def _report_failed_events(inbox: SQLiteInboxAdapter, writer: DriveResultWriter, inbox_id: str) -> None:
    failed = inbox.list_events(inbox_id=inbox_id, status="failed", limit=20)
    diagnostics = inbox.diagnostics([evt.event_id for evt in failed])
    for evt in failed:
        diag = diagnostics.get(evt.event_id)
        writer.handle_failed_event(
            evt,
            error=diag.last_error if diag else None,
            attempts=diag.attempts if diag else 0,
        )


def concurrency_limits(config: HibernautConfig) -> ConcurrencyLimits:
    templates = {**config.executors, **config.roles}
    executors = {
        **config.driver_limits,
        **{n: e.max_concurrency for n, e in templates.items() if e.max_concurrency is not None},
    }
    return ConcurrencyLimits(
        projects={n: p.max_concurrency for n, p in config.projects.items() if p.max_concurrency is not None},
        executors=executors,
        agents={n: a.max_concurrency for n, a in config.agents.items() if a.max_concurrency is not None},
        # A bot's Run only polls Orca for its answer; the work runs on the bot's machine, so it takes no slot here.
        remote_executors=frozenset((*remote_executors(config.runner), *config.runner.autonomous.selected,
                                    *config.bots)),
    )


def bot_executors(config: HibernautConfig, project: ProjectConfig) -> dict[str, ExecutorPort]:
    return {
        name: OrcaBotExecutor(
            OrcaBotSpec(agent_id=name, bot=bot.bot, timeout_seconds=bot.timeout_seconds, poll_seconds=bot.poll_seconds),
            OrcaCLIMailbox(worktree=bot.worktree, environment=bot.environment),
        )
        for name in project.bots if (bot := config.bots.get(name)) is not None
    }


def executor_quota_hold(
    inbox_id: str,
    *,
    pool: AsyncWorkerPool,
    limits: ConcurrencyLimits,
    keys: LimitKeyResolver,
    route: LimitRoute,
) -> Callable[[Event], str | None] | None:
    # A slot taken for relay nodes never runs local work, so remote executors need the check without any limit.
    if not limits.executors and not limits.agents and not limits.remote_executors:
        return route.hold
    return ExecutorQuotaHold(inbox_id, limiter=pool.limiter, on_defer=pool.defer, inner=route.hold,
                             keys_of=lambda event: keys.event_keys(event, route))


def batch_counter(pool: AsyncWorkerPool, keys: LimitKeyResolver) -> Callable[[str, str], None]:
    return lambda inbox_id, agent_id: pool.limiter.count(
        inbox_id, executor_key=keys.driver(agent_id), agent_key=agent_id)


def build_daemon(
    *,
    db_path: str | Path = "./hibernaut.db",
    database: SQLiteDatabase | None = None,
    memory_root: str | Path = "./agent_memory",
    max_concurrency: int = 4,
    llm: LLMBackend | None = None,
    executor_factory: Callable[[str], ExecutorPort] | None = None,
    executors_factory: Callable[[str], Mapping[str, ExecutorPort]] | None = None,
    project_default_executor: str | None = None,
    global_default_executor: str | None = None,
    channel: ChannelPort | None = None,
    min_outbox_interval_seconds: float = 0.0,
    lease_ttl_seconds: float = 60.0,
    new_event_policy: NewEventPolicy = "defer",
    mcp_bearer_token: str | None = None,
    worktree_manager: OrcaWorktreeManager | None = None,
    ingest_only: bool = False,
    gdrive_client: DriveClientProtocol | None = None,
    gdrive_root_folder_id: str | None = None,
    gdrive_pending_folder_id: str | None = None,
    gdrive_in_progress_folder_id: str | None = None,
    gdrive_done_folder_id: str | None = None,
    gdrive_failed_folder_id: str | None = None,
    gdrive_attachments_folder_id: str | None = None,
    gdrive_attachments_dir: str | Path | None = None,
    gdrive_poll_interval_seconds: float = 30.0,
    gdrive_default_inbox_id: str = "default",
    outbox_dir: str | Path | None = None,
    outbox_display_base: str | Path | None = None,
    approval_events_url: str = "http://127.0.0.1:8080/events",
    runs_root: str | Path | None = None,
    limits: ConcurrencyLimits | None = None,
    project_for: Callable[[str], str | None] | None = None,
    ledger: RunLedger | None = None,
    ledger_db_path: str | Path | None = None,
    limiter: ConcurrencyLimiter | None = None,
    memory_hub: GovernedMemoryHub | None = None,
    memory_gc_interval_seconds: float = DEFAULT_GC_INTERVAL_SECONDS,
    memory_tidy: MemoryTidy | None = None,
    expert_mounts: Callable[[str], ExpertMount | None] = lambda inbox_id: None,
) -> AlwaysOnDaemon:
    db = database if database is not None else SQLiteDatabase(db_path)
    if ledger is None and (database is None or ledger_db_path):
        ledger_path = run_ledger_path(db_path, ledger_db_path)
        ledger = RunLedger(ledger_path) if ledger_path is not None else None
    run_ledger = ledger.recorder if ledger is not None else None
    if runs_root is None and database is None and str(db_path) != ":memory:":
        runs_root = Path(db_path).expanduser().resolve().parent / "runs"
    # Directories of Runs that a stop detached; orphans past the retention period are removed at startup.
    open_runs = SQLiteOpenRunStore(db, runs_root) if runs_root is not None else None
    if open_runs is not None:
        open_runs.sweep()
    inbox = SQLiteInboxAdapter(db)
    timers = SQLiteTimerAdapter(db)
    outbox = SQLiteOutboxAdapter(db)
    lock = SQLiteLeaseLockAdapter(db)
    sessions = SQLiteSessionStoreAdapter(db)
    workspaces = SQLiteWorkspaceStore(db)
    if memory_hub is None:
        memory_hub = open_memory_hub(MemoryHubConfig(memory_root=str(memory_root)), ledger=ledger)
    partitions = WorkspacePartitionRegistry(memory_root, hub=memory_hub, mounts=expert_mounts)
    permissions = AutoModePermissionAdapter()
    resolved_channel: ChannelPort = (
        channel if channel is not None else ConsoleChannelAdapter(echo=outbox_dir is None)
    )

    def _send_email_tool(args: dict[str, Any], _caps: RunCapabilities) -> str:
        return f"Email sent to {args.get('to')} (subject={args.get('subject')})"

    def _fetch_status_tool(args: dict[str, Any], _caps: RunCapabilities) -> str:
        return f"status=healthy args={args}"

    default_executor = WhiteboxExecutor(
        llm=llm if llm is not None else RuleBasedDemoLLM(),
        tools={
            "send_email": _send_email_tool,
            "fetch_status": _fetch_status_tool,
        },
    )

    resolved_wt_mgr = worktree_manager or OrcaWorktreeManager(
        workspace_store=workspaces,
        session_store=sessions,
        usage=SQLiteWorkUsage(db).blockers,
    )

    def _quota_hold(inbox_id: str) -> Callable[[Event], str | None] | None:
        return executor_quota_hold(inbox_id, pool=pool, limits=resolved_limits, keys=limit_keys,
                                   route=LimitRoute(default_executor=project_default_executor))

    def _make_worker(inbox_id: str, worker_id: str) -> AgentWorker:
        if executors_factory is not None:
            return AgentWorker(
                worker_id=worker_id,
                receipt_transaction=db.transaction,
                inbox=inbox,
                timers=timers,
                memory=partitions.memory_for(inbox_id),
                permissions=permissions,
                outbox=outbox,
                executors=executors_factory(inbox_id),
                project_default_executor=project_default_executor,
                global_default_executor=global_default_executor,
                on_forward=pool.wake,
                on_worktree_reclaim=lambda wk, _iid=inbox_id: resolved_wt_mgr.reclaim(
                    wk, notify_outbox=outbox, inbox_id=_iid
                ),
                hold=_quota_hold(inbox_id),
                on_batch_start=batch_counter(pool, limit_keys),
                lock=lock,
                sessions=sessions,
                run_start_listener=gdrive_writer,
                open_runs=open_runs,
                run_ledger=run_ledger,
                code_version=__version__,
                lease_ttl_seconds=lease_ttl_seconds,
                new_event_policy=new_event_policy,
            )
        executor = executor_factory(inbox_id) if executor_factory is not None else default_executor
        return AgentWorker(
            worker_id=worker_id,
            receipt_transaction=db.transaction,
            inbox=inbox,
            timers=timers,
            memory=partitions.memory_for(inbox_id),
            permissions=permissions,
            outbox=outbox,
            executor=executor,
            on_forward=pool.wake,
            on_worktree_reclaim=lambda wk, _iid=inbox_id: resolved_wt_mgr.reclaim(
                wk, notify_outbox=outbox, inbox_id=_iid
            ),
            hold=_quota_hold(inbox_id),
            on_batch_start=batch_counter(pool, limit_keys),
            lock=lock,
            sessions=sessions,
            run_start_listener=gdrive_writer,
            open_runs=open_runs,
            run_ledger=run_ledger,
            code_version=__version__,
            lease_ttl_seconds=lease_ttl_seconds,
            new_event_policy=new_event_policy,
        )

    # Read by _make_worker, like pool, when the pool builds a worker; a queued Drive file moves to 执行中/ as its Run starts.
    gdrive_writer: DriveResultWriter | None = None
    if gdrive_client is not None:
        gdrive_writer = DriveResultWriter(
            client=gdrive_client,
            sessions=sessions,
            inner_channel=resolved_channel,
            root_folder_id=gdrive_root_folder_id or None,
            pending_folder_id=gdrive_pending_folder_id or None,
            in_progress_folder_id=gdrive_in_progress_folder_id or None,
            done_folder_id=gdrive_done_folder_id or None,
            failed_folder_id=gdrive_failed_folder_id or None,
            attachments_folder_id=gdrive_attachments_folder_id or None,
            attachments=(
                DriveAttachmentStore(gdrive_client, gdrive_attachments_dir)
                if gdrive_attachments_dir is not None
                else None
            ),
        )
        resolved_channel = gdrive_writer
    if outbox_dir is not None:
        # Outermost: the file is written first, then every existing channel gets the message unchanged.
        resolved_channel = FileOutboxChannel(
            outbox_dir, resolved_channel, events_url=approval_events_url, display_base=outbox_display_base
        )

    def _on_reports(reports: list[RunReport]) -> None:
        if gdrive_writer is None:
            return
        for rep in reports:
            gdrive_writer.handle_run_report(rep)

    def _on_failed(inbox_id: str) -> None:
        if gdrive_writer is None:
            return
        _report_failed_events(inbox, gdrive_writer, inbox_id)

    def _route(inbox_id: str) -> LimitRoute:
        return LimitRoute(project=project_for(inbox_id) if project_for is not None else None,
                          default_executor=project_default_executor)

    resolved_limits = limits or ConcurrencyLimits()
    limit_keys = LimitKeyResolver(
        inbox=inbox, sessions=sessions, open_runs=open_runs, route=_route,
        global_default_executor=global_default_executor or (
            default_executor.executor_id if executors_factory is None and executor_factory is None else None
        ),
    )
    pool = AsyncWorkerPool(
        worker_factory=_make_worker,
        max_concurrency=max_concurrency,
        limits=resolved_limits,
        limit_keys=limit_keys,
        limiter=limiter,
        on_run_reports=_on_reports if gdrive_writer is not None else None,
        on_inbox_failed=_on_failed if gdrive_writer is not None else None,
        # Events a stopped process accepted while draining, and Runs it detached, are picked up here.
        pending_inboxes=startup_inboxes(inbox, open_runs),
    )
    # An ingest-only pool never runs but still collects wakes, so a config reload can hand them to a running pool.
    handler = EventHandler(inbox=inbox, on_wake=pool.wake)
    scheduler = TimerScheduler(timers=timers, inbox=inbox, on_wake=pool.wake)
    dispatcher = OutboxDispatcher(
        outbox=outbox,
        channel=resolved_channel,
        min_interval_seconds=min_outbox_interval_seconds,
    )
    mcp_server = MCPServerAdapter(
        handler=handler,
        sessions=sessions,
        workspaces=workspaces,
        lock=lock,
        inbox=inbox,
        worktree_manager=resolved_wt_mgr,
        outbox=outbox,
        bearer_token=mcp_bearer_token,
        ledger=ledger,
        memory=MemoryControlPlane(memory_hub, ledger),
        deliveries=SQLiteDeliveryStore(db),
        usage=SQLiteWorkUsage(db),
    )

    return AlwaysOnDaemon(
        db=db,
        partitions=partitions,
        handler=handler,
        scheduler=scheduler,
        dispatcher=dispatcher,
        pool=pool,
        inbox=inbox,
        timers=timers,
        outbox=outbox,
        lock=lock,
        sessions=sessions,
        workspaces=workspaces,
        channel=resolved_channel,
        gdrive_poller=(
            DriveTaskPoller(
                handler,
                client=gdrive_client,
                default_inbox_id=gdrive_default_inbox_id,
                root_folder_id=gdrive_root_folder_id or None,
                pending_folder_id=gdrive_pending_folder_id or None,
                in_progress_folder_id=gdrive_in_progress_folder_id or None,
                done_folder_id=gdrive_done_folder_id or None,
                failed_folder_id=gdrive_failed_folder_id or None,
                sessions=sessions,
            )
            if gdrive_client is not None
            else None
        ),
        gdrive_result_writer=gdrive_writer,
        mcp_server=mcp_server,
        gdrive_poll_interval_seconds=gdrive_poll_interval_seconds,
        ingest_only=ingest_only,
        open_runs=open_runs,
        ledger=ledger,
        memory_hub=memory_hub,
        memory_gc=MemoryGarbageCollector(memory_hub, sessions, memory_tidy) if memory_gc_interval_seconds > 0 else None,
        memory_gc_interval_seconds=memory_gc_interval_seconds,
    )


def project_routes(
    router: ProjectRouter[ProjectConfig], grouped: Collection[str], runtime_default: str | None = None
) -> Callable[[str], InboxRoute | None]:
    # The route of a project inbox; a project group's inbox is an entrance like the main inbox. None outside projects.
    def route(inbox_id: str) -> InboxRoute | None:
        try:
            check_inbox_id(inbox_id)
            project = router.resolve(inbox_id)
        except (ValueError, AmbiguousProjectMatch):
            return None
        if project is None:
            return None
        found = project.route(inbox_id, runtime_default)
        return replace(found, entrance=True) if inbox_id in grouped else found

    return route


def projectless_inboxes(config: HibernautConfig) -> Callable[[str], bool]:
    return lambda inbox_id: config.runtime.workdir_binding(inbox_id) is not None


def _permissions(link: RunnerLinkConfig) -> AutoModePermissionAdapter:
    if not link.enabled:
        return AutoModePermissionAdapter()
    return AutoModePermissionAdapter(
        allow_tools=AutoModePermissionAdapter.DEFAULT_ALLOW_TOOLS | link.allow_tools,
        block_tools=AutoModePermissionAdapter.DEFAULT_BLOCK_TOOLS | link.block_tools,
    )


def followup_projects(
    config: HibernautConfig, gate: Callable[[str, str | None], PermissionPort],
    routes: Callable[[str], InboxRoute | None],
) -> list[FollowupProject]:
    # Every project whose main inbox has a Steward, which takes what the look-around sends; its permission table, as
    # that Steward has it, says what is sent.
    found: list[FollowupProject] = []
    for project in config.projects.values():
        route = project.route(project.inbox_id, config.runtime.default_agent)
        if not route.steward_inbox:
            continue
        agent = resolve_agent_id(None, None, route.binding, project.default_agent, config.runtime.default_agent)
        delivery = project.delivery

        def owns(inbox_id: str, name: str = project.name) -> bool:
            there = routes(inbox_id)
            return there is not None and there.project == name

        def holds_tasks(inbox_id: str, name: str = project.name) -> bool:
            there = routes(inbox_id)
            return task_inbox(there) and there is not None and there.project == name

        found.append(FollowupProject(
            name=project.name, main_inbox=project.inbox_id, repo=project.repo if delivery is not None else "",
            checkout=project.checkout, base_branch=delivery.base_branch if delivery is not None else "main",
            gh=delivery.gh_command if delivery is not None else "gh", gate=gate(project.inbox_id, agent),
            owns=owns, holds_tasks=holds_tasks,
        ))
    return found


def failed_runs(ledger: RunLedger | None, inbox: SQLiteInboxAdapter, since: str) -> list[FailedRun]:
    # The look-around's retries: what each failed Run was asked, from its own first event (a long conversation's
    # session began with something else), or the first event of its session.
    if ledger is None:
        return []
    runs = ledger.retryable_failures(since)
    own = inbox.events_by_id([event_id for run, _kind in runs for event_id in run.event_ids])
    firsts = inbox.first_events([run.session_id for run, _kind in runs])
    found: list[FailedRun] = []
    for run, kind in runs:
        # Every event the Run took: a later one may correct an earlier one.
        events = [own[e] for e in run.event_ids if e in own] or [
            first for first in (firsts.get(run.session_id),) if first is not None]
        title = next((v.strip() for event in events for k in ("title", "subject")
                      if isinstance(v := event.payload.get(k), str) and v.strip()), run.correlation_key or run.session_id)
        request = "\n\n".join(found_text for event in events if (found_text := next(
            (v.strip() for k in ("text", "body", "requirements")
             if isinstance(v := event.payload.get(k), str) and v.strip()), "")))
        found.append(FailedRun(
            run_id=run.run_id, inbox_id=run.inbox_id, session_id=run.session_id,
            key=run.correlation_key or run.work_key or run.session_id, error_kind=kind,
            error=" ".join((run.error_summary or "").split())[:300], title=title, request=request,
        ))
    return found


def permission_scope(config: HibernautConfig) -> Callable[[str, str | None], AutoModePermissionAdapter]:
    # (inbox_id, agent_id) -> the gate of that Run: the defaults with [runner]'s lists, then the project's table, then
    # the table of the agent's role in it. An inbox of no project, or a project without a table, gets the defaults.
    declarative_launches = frozenset(f"{name}.launch" for name in config.declarative_agents)
    if declarative_launches:
        if config.runner.enabled:
            base = AutoModePermissionAdapter(
                allow_tools=AutoModePermissionAdapter.DEFAULT_ALLOW_TOOLS | config.runner.allow_tools | declarative_launches,
                block_tools=AutoModePermissionAdapter.DEFAULT_BLOCK_TOOLS | config.runner.block_tools,
            )
        else:
            base = AutoModePermissionAdapter(
                allow_tools=AutoModePermissionAdapter.DEFAULT_ALLOW_TOOLS | declarative_launches,
            )
    else:
        base = _permissions(config.runner)
    router = ProjectRouter(config.projects.values())
    built: dict[tuple[str | None, str], AutoModePermissionAdapter] = {}

    def agent_base(agent_id: str | None) -> AutoModePermissionAdapter:
        meta = config.declarative_agents.get(agent_id) if agent_id else None
        if meta is None or not meta.default_allow_tools:
            return base
        key = (None, meta.source.agent_id)
        if key not in built:
            tiers: dict[str, PermissionTier] = {tool: "allow" for tool in meta.default_allow_tools}
            built[key] = base.with_tables(PermissionTable(tiers=tiers))
        return built[key]

    def scoped(inbox_id: str, agent_id: str | None = None) -> AutoModePermissionAdapter:
        project = router.resolve(inbox_id)
        table = project.permissions if project is not None else None
        scoped_base = agent_base(agent_id)
        if project is None or table is None:
            return scoped_base
        agent = config.agents.get(agent_id) if agent_id else None
        role = agent.role if agent is not None and agent.role and agent.role in table.roles else ""
        key = (project.name, f"{agent_id or ''}:{role}")
        if key not in built:
            built[key] = scoped_base.with_tables(table, *((table.roles[role],) if role else ()))
        return built[key]

    return scoped


def build_daemon_from_config(
    config: HibernautConfig,
    *,
    channel: ChannelPort | None = None,
    database: SQLiteDatabase | None = None,
    demo: bool = False,
    gdrive_client: DriveClientProtocol | None = None,
    switchboard: SwitchboardHandle | None = None,
    # Only the active daemon owns timer reconciliation and Switchboard delivery.
    attach: bool = True,
    ledger: RunLedger | None = None,
    stage_host_node: bool = False,
    runner: RunnerHandle | None = None,
    limiter: ConcurrencyLimiter | None = None,
    memory_hub: GovernedMemoryHub | None = None,
    collaboration: CollaborationRuntime | None = None,
    forward_targets: ForwardTargets | None = None,
    memory_access: MemoryAccess | None = None,
    reloads: ReloadStatus | None = None,
) -> AlwaysOnDaemon:
    # Every inbox -> project lookup goes through the router, so pattern-matched inboxes get their project's settings
    # and an inbox matching two projects raises AmbiguousProjectMatch instead of picking one.
    router = ProjectRouter(config.projects.values())
    gate = permission_scope(config)
    inbox_checkout_map = router.inbox_map(lambda p: p.checkout)
    entrances = group_entrances(config)
    grouped = frozenset(group.inbox_id for group in config.feishu_groups)
    in_project_route = project_routes(router, grouped, config.runtime.default_agent)

    resolved_channel = channel if channel is not None else ConsoleChannelAdapter(echo=not config.channels.outbox_dir)
    if switchboard is not None:
        resolved_channel = SwitchboardChannelAdapter(
            switchboard_bus(switchboard).publish, fallback=resolved_channel,
            push_policy=NotificationPolicyEngine() if config.collaboration.enabled else None,
            card_group=entrances.card_group,
        )

    mcp_token = (
        (os.environ.get(config.channels.mcp_token_env) or None)
        if config.channels.mcp_enabled
        else None
    )

    has_configured_executor = (
        config.runtime.default_executor in config.executors
        or config.runtime.default_executor in config.roles
        or config.runtime.default_executor in config.declarative_agents
        or config.runtime.default_executor in config.runner.autonomous.selected
    )
    ingest_only = (not demo) and (not has_configured_executor)
    if ingest_only:
        print(
            f"[hibernaut] Executor '{config.runtime.default_executor}' is not configured in "
            "[executors]; starting in ingest-only mode (events remain pending). "
            "Pass --demo to enable RuleBasedDemoLLM.",
            file=sys.stderr,
            flush=True,
        )

    resolved_gdrive_client: DriveClientProtocol | None = gdrive_client
    if resolved_gdrive_client is None and config.gdrive.enabled:
        try:
            proxy_token = read_private_token(Path(config.gdrive.proxy_token_file))
        except ValueError as exc:
            print(f"[hibernaut] [gdrive] {exc}; skipping Google Drive task poller.", file=sys.stderr, flush=True)
        else:
            resolved_gdrive_client = ProxiedDriveClient(
                CredentialProxyClient(config.gdrive.proxy_url, timeout_seconds=60.0, token=proxy_token),
                service_name=config.gdrive.proxy_service,
            )

    peer_projects = [p.name for p in config.projects.values() if p.handoff == "peer" and p.terminal_backend == "orca"]
    if has_configured_executor and not demo and peer_projects:
        # Fails before anything runs: a peer-handoff task sent with no receiver would have nowhere to answer.
        # ValueError, like any unusable setting: a cold start exits, a hot reload keeps the running generation.
        try:
            require_receiver(config.peer)
        except ClaudeCodeError as exc:
            raise ValueError(
                f"handoff = \"peer\" for {', '.join(peer_projects)}, but {exc}"
            ) from exc

    limits = concurrency_limits(config)
    # Made here, not in the pool: Runs falling back from relay nodes take this host's slots from it too.
    if limiter is None:
        limiter = ConcurrencyLimiter(config.runtime.max_concurrency, limits)

    def _project_name(inbox_id: str) -> str | None:
        project = router.resolve(inbox_id)
        return project.name if project is not None else None

    if ledger is None and (database is None or config.runtime.ledger_db_path):
        ledger_path = run_ledger_path(config.runtime.db_path, config.runtime.ledger_db_path)
        ledger = RunLedger(ledger_path) if ledger_path is not None else None
    opened_hub = memory_hub is None
    if memory_hub is None:
        memory_hub = open_memory_hub(config.memory_hub.hub_config(config.runtime.memory_root), ledger=ledger)
    memory_hub.is_projectless = projectless_inboxes(config)
    if collaboration is None:
        collaboration = open_collaboration(config.collaboration, memory_hub)

    def _expert_mount(inbox_id: str) -> ExpertMount | None:
        plan = config.expert_plan(inbox_id)
        return ExpertMount(plan, collaboration.role_store) if plan is not None and collaboration is not None else None

    daemon = build_daemon(
        db_path=config.runtime.db_path,
        database=database,
        memory_hub=memory_hub,
        memory_gc_interval_seconds=config.memory_hub.gc_interval_seconds,
        memory_tidy=MemoryTidy(
            CredentialProxyClient(config.credential_proxy.url, headers={"anthropic-version": "2023-06-01"}),
            config.credential_proxy.anthropic_service, config.memory_hub.tidy_model,
        ) if config.memory_hub.tidy_model and not demo else None,
        expert_mounts=_expert_mount,
        limits=limits,
        project_for=_project_name,
        memory_root=config.runtime.memory_root,
        max_concurrency=config.runtime.max_concurrency,
        channel=resolved_channel,
        new_event_policy=config.runtime.new_event_policy,
        mcp_bearer_token=mcp_token,
        ingest_only=ingest_only,
        gdrive_client=resolved_gdrive_client,
        gdrive_root_folder_id=config.gdrive.root_folder_id or None,
        gdrive_pending_folder_id=config.gdrive.pending_folder_id or None,
        gdrive_in_progress_folder_id=config.gdrive.in_progress_folder_id or None,
        gdrive_done_folder_id=config.gdrive.done_folder_id or None,
        gdrive_failed_folder_id=config.gdrive.failed_folder_id or None,
        gdrive_attachments_folder_id=config.gdrive.attachments_folder_id or None,
        gdrive_attachments_dir=(
            config.gdrive.attachments_dir
            or Path(config.runtime.db_path).expanduser().resolve().parent / "attachments"
        ),
        gdrive_poll_interval_seconds=config.gdrive.poll_interval_seconds,
        gdrive_default_inbox_id=config.gdrive.default_inbox_id,
        outbox_dir=config.channels.outbox_dir or None,
        outbox_display_base=config.config_dir or None,
        approval_events_url=local_events_url(config.channels.host, config.channels.port),
        runs_root=Path(config.runtime.db_path).expanduser().resolve().parent / "runs",
        ledger=ledger,
        ledger_db_path=config.runtime.ledger_db_path or None,
        limiter=limiter,
    )

    targets = forward_targets if forward_targets is not None else ForwardTargets(config)
    daemon.forward_targets = targets
    daemon.reloads = reloads if reloads is not None else ReloadStatus()

    channel_at = channel_path(config.runtime.db_path) if not demo else None
    if memory_access is None and channel_at is not None:
        memory_access = MemoryAccess(grants=SQLiteMemoryGrantStore(daemon.db), sessions=daemon.sessions, path=channel_at)
        memory_access.activate(daemon.partitions.memory_for, gate)
    daemon.memory_access = memory_access

    attempts = AttemptNotes(store=SQLiteAttemptStore(daemon.db), memory_for=daemon.partitions.memory_for)
    if not demo:
        daemon.sessions.on_closed = attempts.session_closed

    wt_mgr_by_project: dict[str, OrcaWorktreeManager] = {}
    if config.runner.enabled and not demo:
        # A reload passes the running one, whose settings cannot change without a restart.
        daemon.runner = runner if runner is not None else open_runner(config)
        node_port = daemon.runner.node_port if daemon.runner is not None else None
        if node_port is not None:
            # Nodes that follow main move to the code this host runs, never ahead of it.
            node_port.host_labels = host_labels()
        if daemon.runner is not None and node_port is not None:
            node_workspaces = SQLiteNodeWorkspaceStore(daemon.db)
            daemon.runner.attach_node_workspaces(node_workspaces)

            def _node_target(project_key: str) -> NodeReclaimTarget | None:
                project = config.projects.get(project_key)
                if project is None:
                    return None
                return NodeReclaimTarget(Path(project.checkout),
                                         project.delivery.remote if project.delivery is not None else "origin")

            def _storage_key(project: str, inbox: str, key: str) -> str:
                return wt_mgr_by_project[project].workspace_key(inbox, key)

            daemon.node_reclaimer = NodeWorkspaceReclaimer(store=node_workspaces, runner=node_port,
                                                           target_for=_node_target, storage_key=_storage_key)
        if daemon.runner is not None and not stage_host_node:
            daemon.runner.attach_notice_outbox(daemon.outbox)
            if daemon.node_reclaimer is not None:
                daemon.runner.attach_node_reclaim(daemon.node_reclaimer)

    if has_configured_executor and not demo:
        # Instantiate all configured [executors.<id>] per project so AgentWorker can sticky-route.
        # Role executors are rebuilt with each config reload, so the next run uses the new profile and launcher.
        terminal_bindings = SQLiteTerminalBindingStore(daemon.db)
        def _trust_check(workdir: Path, workspace: str) -> str | None:
            return task_worktree_refusal(daemon.workspaces, workdir, workspace)

        terminal_runner = OrcaVisibleRunner(bindings=terminal_bindings, trust_check=_trust_check)

        def _notify(inbox_id: str, text: str) -> None:
            daemon.outbox.enqueue(inbox_id, text, metadata={"kind": "peer_notice"})

        def _reviewer_switched(notice: SwitchNotice, text: str) -> None:
            daemon.outbox.enqueue(notice.inbox_id, text, metadata=dict(notice.metadata))

        # Projects with handoff = "peer" share one runner; the receiver's inbox and cursor live outside any Run.
        peer_runner = OrcaVisibleRunner(
            bindings=terminal_bindings, notify=_notify, trust_check=_trust_check,
            peer=PeerHandoff(config.peer, SQLitePeerMailbox(daemon.db, config.peer.receiver)),
        )
        cli_terminal = OrcaCommandTerminal()
        # An independently dispatched review finds its developer only through bindings this runtime recorded.
        developer_peers = DeveloperPeerResolver(
            sessions=daemon.sessions,
            bindings=terminal_bindings,
            developer_executors=[name for name, role in config.roles.items() if role.sde is not None],
            registry=registry_dirs(default_transcript_roots()),
        )
        tasks = SQLiteTaskMetadataStore(daemon.db)

        deliveries = SQLiteDeliveryStore(daemon.db)
        reviewer_store = SQLiteReviewerStore(daemon.db)
        usage = SQLiteWorkUsage(daemon.db)

        def _approval_pr(session: SessionRef) -> ApprovalPR | None:
            stage = stoppable_approval(session.checkpoint)
            if stage not in ("delivery_pending", "needs_input"):
                return None
            project = router.resolve(session.inbox_id)
            if project is None:
                return None
            if stage == "needs_input":
                url = question_pr(approval_question(session.checkpoint), project.repo)
            else:
                if not session.work_key:
                    return None
                key = wt_mgr_by_project[project.name].workspace_key(session.inbox_id, session.work_key)
                record = DeliveryRecord.from_dict(deliveries.get(key))
                url = record.pr_url or (f"https://github.com/{project.repo}/pull/{record.pr_number}" if record.pr_number else "")
            return check_approval_pr(project.repo, url, project.delivery.gh_command if project.delivery else "gh",
                                     Path(project.checkout).expanduser(), gate(session.inbox_id, session.executor_id))

        def _reject_approval(session: SessionRef, reason: str) -> None:
            request = session.pending_request_id
            if not request or not stoppable_approval(session.checkpoint):
                return
            with daemon.db.transaction():
                current = daemon.sessions.find_by_request_id(request)
                if current is None or current.session_id != session.session_id or current.status != "suspended":
                    return
                if daemon.inbox.has_approval_reply(session.inbox_id, request):
                    return
                daemon.handler.queue(Event(
                    inbox_id=session.inbox_id, session_id=session.session_id, source=REJECTION_SOURCE, external_id=request,
                    payload={"event_type": "approval.decided", "approval_request_id": request, "task": session.work_key,
                             "approved": False, "comment": reason},
                ))
                daemon.outbox.withdraw_approval(request)

        def _approval_current(inbox_id: str, request: str) -> bool:
            # A paced or digest card can become due before the patrol runs, or be withdrawn after fetch_pending().
            session = daemon.sessions.find_by_request_id(request)
            if (session is not None and session.inbox_id == inbox_id
                    and stoppable_approval(session.checkpoint) == "delivery_pending"):
                pr = _approval_pr(session)
                if pr is not None and pr.state in ("MERGED", "CLOSED"):
                    _reject_approval(session, pr.evidence)
                    return False
            return daemon.outbox.approval_card(request) is not None

        daemon.dispatcher.approval_current = _approval_current

        def _steward(
            role: RoleConfig, project: ProjectConfig | None, no_terminal: str | None
        ) -> StewardExecutor:
            def in_project(inbox_id: str) -> bool:
                try:
                    return project is not None and router.resolve(inbox_id) is project
                except AmbiguousProjectMatch:
                    return False

            return StewardExecutor(
                profile=role.profile,
                checkouts=inbox_checkout_map,
                approval_pr=_approval_pr,
                sessions=daemon.sessions,
                events=daemon.inbox,
                manifest=lambda: build_routing_manifest(project) if project is not None else "",
                in_project=in_project,
                terminal=cli_terminal if no_terminal is None else TerminalUnavailable(no_terminal),
                workdir=role.workdir,
                branch=role.branch,
                group=_project_group,
                release=_release_tools(project),
                open_tasks=lambda: open_tasks(project=project.name, routes=in_project_route, sessions=daemon.sessions,
                                              inbox=daemon.inbox) if project is not None else (),
            )

        def _release_tools(project: ProjectConfig | None) -> ReleaseTagTools | None:
            if project is None or project.release is None or project.delivery is None:
                return None
            delivery = project.delivery
            return ReleaseTagTools(
                project=project.name, repo=project.repo, checkout=str(Path(project.checkout).expanduser()),
                inbox_id=project.inbox_id, config=project.release,
                events_url=f"http://{config.channels.host}:{config.channels.port}/events",
                # Queued when the deployment has come to something; the handler exists by then.
                report=lambda event: daemon.handler.queue(event),
                base_branch=delivery.base_branch, remote=delivery.remote,
                git_command=delivery.git_command, gh_command=delivery.gh_command,
            )

        def _project_group(inbox_id: str) -> GroupRoster | None:
            group = entrances.group_of(inbox_id)
            if group is None or group.project is None:
                return None
            return GroupRoster(chat_id=group.chat_id, owners=group.approvers,
                               partners=group.members - group.approvers)

        def _delivers(inbox_id: str) -> bool:
            try:
                project = router.resolve(inbox_id)
            except AmbiguousProjectMatch:
                return False
            return project is not None and project.delivery is not None

        ops_status = SQLiteOpsStatus(
            daemon.db, timers=lambda: config.timers, delivers=_delivers, runs=ledger_runs(daemon.ledger),
            sde_agents=lambda: frozenset(
                name for name, agent in config.agents.items()
                if agent.role is not None and agent.role == SDE_ROLE
            ),
        )

        nodes = daemon.runner.node_port if daemon.runner is not None else None
        if nodes is not None:
            node_hub, root, host_commit = nodes, checkout_root(), running_commit()

            def _node_versions() -> dict[str, Any]:
                return node_versions(
                    (NodeSeen(rec.runner_id, rec.online, rec.capabilities.labels) for rec in node_hub.registry.list_all()),
                    host_commit=host_commit, behind=lambda commit, host: commits_behind(root, commit, host),
                )

            ops_status = WithNodeVersions(ops_status, _node_versions)
        # The chat's Steward reads the same status as the system Steward, without any system tool.
        runtime_status = RuntimeStatus(ops_status, daemon.reloads)

        def _operator_tool(name: str, args: dict[str, Any]) -> dict[str, Any]:
            # The look-around acts only through the operator's own MCP entrances, set up further below.
            assert daemon.mcp_server is not None
            return daemon.mcp_server.call_tool(name, args)

        def _consult(session: SessionRef, brief: str, question: str) -> tuple[str, str] | None:
            # The consultation a new stuck approval gets (AgentWorker._dispatcher_question), for one that never had it.
            request = session.pending_request_id or ""
            spec = session.forward
            # Whatever the routes say now, one already asked stays with whoever has it.
            before = daemon.inbox.consultation(request)
            if before is not None and before[0] == "open":
                return before[1], "queued"
            if before is not None:
                if daemon.outbox.approval_card(request) is None:
                    # Consulted when it suspended, so it never had a card: the person gets one where the task answers.
                    daemon.outbox.enqueue(session.inbox_id, f"[sde] 派活方处理过，仍卡着：{question}\n批准或拒绝。", {
                        "kind": "approval_request", "outcome_kind": "suspend", "request_id": request,
                        "approval_request_id": request, "session_id": session.session_id,
                        **({"correlation_key": session.correlation_key} if session.correlation_key else {}),
                        **({key: value for key, value in (("reply_channel", spec.reply_channel),
                                                          ("reply_target", spec.reply_target)) if value}
                           if spec else {}),
                    })
                return before[1], "answered"
            parents = list(spec.question_parents) if spec else []
            if spec is not None and spec.forwarded_from and not parents:
                # Forwarded before question_parents were kept: which session dispatched it is not known for sure.
                return None
            asked = dispatcher_question(
                session.inbox_id, session.executor_id or "",
                {"request": session.pending_request_id, "asker": session.session_id, "brief": brief,
                 "question": question, "findings": "", "parents": parents},
                sessions=daemon.sessions, permissions=gate(session.inbox_id, session.executor_id), routes=_route,
                named=spec.question_inbox if spec else None, fallback=True,
            )
            if asked is None:
                return None
            _, duplicate = daemon.inbox.append(asked)
            if not duplicate:
                daemon.pool.wake(asked.inbox_id)
            return asked.inbox_id, "sent"

        look_around_followups = LookAroundFollowups(
            projects=lambda: followup_projects(config, gate, in_project_route), deliveries=deliveries,
            sessions=daemon.sessions, queued=daemon.inbox.list_queued, sent=daemon.inbox.inboxes_of,
            failed_runs=lambda since: failed_runs(daemon.ledger, daemon.inbox, since),
            open_task=lambda project, key: bool(open_tasks(project=project, routes=in_project_route,
                                                           sessions=daemon.sessions, inbox=daemon.inbox, key=key)),
            call=_operator_tool,
        )
        look_around_triage = LookAroundTriage(
            workspaces=daemon.workspaces, deliveries=deliveries, sessions=daemon.sessions,
            target_for=lambda record: _sweep_target(record), activity=usage.activity, call=_operator_tool,
            approval_pr=_approval_pr, reject_approval=_reject_approval,
            consult=_consult, card=daemon.outbox.approval_card, followups=look_around_followups.run,
        )
        report_at = config.collaboration.look_around_report_at
        look_around_report = (
            LookAroundReporter(collaboration.suggestions, report_at, rejections=daemon.inbox.approval_rejections)
            if collaboration is not None and collaboration.suggestions is not None and report_at is not None else None
        )

        def _drive_sources() -> DriveSources:
            # Read anew for each repository: the proxy's client token, never a Google credential.
            gdrive = config.gdrive
            return ProxiedDriveClient(
                CredentialProxyClient(gdrive.proxy_url, timeout_seconds=300.0,
                                      token=read_private_token(Path(gdrive.proxy_token_file))),
                service_name=gdrive.proxy_service,
            )

        def _bound_steward(role: RoleConfig, bound: WorkdirBinding) -> StewardExecutor:
            def listed(inbox_id: str) -> tuple[ProjectConfig, ...]:
                route = _route(inbox_id)
                allowed = route.forward_to if route is not None else ()
                return tuple(p for target in allowed for p in config.projects.values() if p.inbox_id == target)

            def systems(inbox_id: str) -> tuple[WorkdirBinding, ...]:
                route = _route(inbox_id)
                return tuple(b for b in config.runtime.inbox_bindings
                             if b.person_only and route is not None and b.rule.literal in route.forward_to)

            inbox = bound.rule.literal or ""

            def readable(inbox_id: str, asked: str) -> bool:
                if any(b.rule.literal == asked for b in systems(inbox_id)):
                    return True
                try:
                    project = router.resolve(asked)
                except AmbiguousProjectMatch:
                    return False
                return project is not None and project in listed(inbox_id)

            return StewardExecutor(
                profile=role.profile,
                checkouts=inbox_checkout_map,
                approval_pr=_approval_pr,
                sessions=daemon.sessions,
                events=daemon.inbox,
                manifest=lambda: "",
                in_project=lambda _inbox_id: False,
                terminal=cli_terminal,
                workdir=bound.workdir,
                branch=role.branch,
                scope=GlobalScope(
                    manifest=lambda inbox_id: build_system_manifest(
                        inbox_id, bound.binding, tuple(config.agents.values()), ops=bound.ops_tools,
                    ) if bound.person_only else build_global_manifest(
                        inbox_id, bound.binding, tuple(config.agents.values()), listed(inbox_id),
                        config.runtime.default_agent, systems(inbox_id),
                        repo_owner=config.repo_tools.owner if bound.repo_tools else "",
                        repo_owners=config.repo_tools.allowed_owners,
                    ),
                    readable=readable,
                    system=SystemToolbox(
                        reloads=daemon.reloads,
                        allowed=lambda: targets.has_system_tools(inbox),
                        status=ops_status,
                    ) if bound.system_tools else None,
                    status=None if bound.person_only else runtime_status,
                    publish_suggestions=(collaboration.suggestions.publish
                                         if collaboration is not None and collaboration.suggestions is not None else None),
                    triage=None if bound.person_only else look_around_triage.run,
                    report=None if bound.person_only else look_around_report,
                    repo=RepoCreator(
                        config=lambda: targets.repo_tools(inbox), drive=_drive_sources,
                    ) if bound.repo_tools else None,
                    ops=DokployTools(
                        script=config.ops_tools.dokploy_script, workdir=bound.workdir,
                        staging=config.ops_tools.staging_environments, timeout=config.ops_tools.timeout_seconds,
                        allowed=lambda: targets.has_ops_tools(inbox),
                        proxy=DokployProxyClient(url=config.ops_tools.dokploy_proxy_url,
                                                 token_file=config.ops_tools.dokploy_proxy_token_file)
                        if config.ops_tools.dokploy_proxy_url else None,
                    ) if bound.ops_tools else None,
                ),
            )

        def _declarative_validate(loaded: LoadedDeclarative) -> None:
            validate_toolset_requirements(loaded.toolsets, targets.toolset_validation_context(loaded.workspace))

        def _declarative_executors(
            project: ProjectConfig | None, bound: WorkdirBinding | None,
        ) -> dict[str, ExecutorPort]:
            if not config.declarative_agents:
                return {}
            if project is not None:
                def project_in_project(inbox_id: str) -> bool:
                    try:
                        return router.resolve(inbox_id) is project
                    except AmbiguousProjectMatch:
                        return False

                def project_manifest(_inbox_id: str) -> str:
                    return build_routing_manifest(project)

                in_project: Callable[[str], bool] = project_in_project
                manifest: Callable[[str], str] = project_manifest
                projectless = False
            elif bound is not None:
                inbox = bound.rule.literal or ""

                def bound_listed(inbox_id: str) -> tuple[ProjectConfig, ...]:
                    route = _route(inbox_id)
                    allowed = route.forward_to if route is not None else ()
                    return tuple(p for target in allowed for p in config.projects.values() if p.inbox_id == target)

                def bound_systems(inbox_id: str) -> tuple[WorkdirBinding, ...]:
                    route = _route(inbox_id)
                    return tuple(b for b in config.runtime.inbox_bindings
                                 if b.person_only and route is not None and b.rule.literal in route.forward_to)

                def bound_in_project(asked: str) -> bool:
                    if asked == inbox or any(b.rule.literal == asked for b in bound_systems(inbox)):
                        return True
                    try:
                        found = router.resolve(asked)
                    except AmbiguousProjectMatch:
                        return False
                    return found is not None and found in bound_listed(inbox)

                def bound_manifest(inbox_id: str) -> str:
                    if bound.person_only:
                        return build_system_manifest(inbox_id, bound.binding, tuple(config.agents.values()),
                                                     ops=bound.ops_tools)
                    return build_global_manifest(
                        inbox_id, bound.binding, tuple(config.agents.values()), bound_listed(inbox_id),
                        config.runtime.default_agent, bound_systems(inbox_id),
                        repo_owner=config.repo_tools.owner if bound.repo_tools else "",
                        repo_owners=config.repo_tools.allowed_owners,
                    )

                in_project = bound_in_project
                manifest = bound_manifest
                projectless = True
            else:
                def empty_in_project(_inbox_id: str) -> bool:
                    return False

                def empty_manifest(_inbox_id: str) -> str:
                    return ""

                in_project = empty_in_project
                manifest = empty_manifest
                projectless = True

            built: dict[str, ExecutorPort] = {}
            for agent_id, meta in config.declarative_agents.items():
                def system_allowed(aid: str = agent_id) -> bool:
                    return targets.declarative_toolset(aid, "system_ops")

                def repo_config(aid: str = agent_id) -> RepoToolsConfig | None:
                    return targets.declarative_repo_tools(aid)

                def ops_for(workdir: str, aid: str = agent_id) -> DokployTools:
                    return DokployTools(
                        script=config.ops_tools.dokploy_script, workdir=workdir,
                        staging=config.ops_tools.staging_environments, timeout=config.ops_tools.timeout_seconds,
                        allowed=lambda: targets.declarative_toolset(aid, "dokploy"),
                        proxy=DokployProxyClient(url=config.ops_tools.dokploy_proxy_url,
                                                 token_file=config.ops_tools.dokploy_proxy_token_file)
                        if config.ops_tools.dokploy_proxy_url else None,
                    )

                services = DeclarativeServices(
                    checkouts=inbox_checkout_map,
                    sessions=daemon.sessions,
                    events=daemon.inbox,
                    in_project=in_project,
                    manifest=manifest,
                    projectless=projectless,
                    system=SystemToolbox(reloads=daemon.reloads, allowed=system_allowed, status=ops_status),
                    status=runtime_status,
                    repo=RepoCreator(config=repo_config, drive=_drive_sources),
                    ops_for=ops_for,
                    bound_workdir=bound.workdir if bound is not None else "",
                )
                built[agent_id] = DeclarativeAgentExecutor(
                    source=meta.source, services=services, validate_loaded=_declarative_validate,
                )
            return built

        def _role_executors(
            wt_mgr: OrcaWorktreeManager, no_terminal: str | None, project: ProjectConfig | None = None,
        ) -> dict[str, ExecutorPort]:
            # no_terminal says why this inbox has no terminal backend; None means Orca opens the sessions.
            # Each SDE run reviews through the reviewer built for the same project and config generation.
            runner = peer_runner if project is not None and project.handoff == "peer" else terminal_runner
            delivery = project.delivery if project is not None else None

            def terminal(role: RoleConfig) -> OrcaVisibleRunner | TerminalUnavailable | None:
                if not role.interactive:
                    return None
                return runner if no_terminal is None else TerminalUnavailable(no_terminal)

            reviewers: dict[str, CoderReviewerExecutor] = {
                name: CoderReviewerExecutor(profile=role.profile, workspaces=daemon.workspaces,
                                            terminal=terminal(role), peers=developer_peers, tasks=tasks,
                                            workspace_key=wt_mgr.workspace_key)
                for name, role in config.roles.items()
                if role.role == CODE_REVIEWER_ROLE
            }
            templates = {**DEFAULT_CLI_TEMPLATES, **config.executors}

            def reviewer_for(name: str) -> Reviewer | None:
                # Config parsing guarantees the name is a code-reviewer executor or a CLI template.
                if name in reviewers:
                    return reviewers[name]
                template = templates.get(name)
                if template is None:
                    return None
                # A CLI review that asks for a terminal runs as a subprocess where the project has none.
                return CLIReviewer(template=template,
                                   terminal=cli_terminal if no_terminal is None else TerminalUnavailable(no_terminal))

            built: dict[str, ExecutorPort] = dict(reviewers)
            for name, role in config.roles.items():
                spec = config.role_specs[role.role]
                if not spec.builtin:
                    # A role written as data ([roles.<name>]) runs on the generic role executor.
                    built[name] = RoleExecutor(spec=spec, profile=role.profile, checkouts=inbox_checkout_map,
                                               terminal=terminal(role))
                    continue
                if role.role == STEWARD_ROLE:
                    built[name] = _steward(role, project, no_terminal)
                if role.sde is None:
                    continue
                built[name] = SDEExecutor(
                    profile=role.profile,
                    options=role.sde,
                    # A list has no reviewer of its own: the pool chooses one per task.
                    reviewer=(reviewer_for(role.sde.reviewer)
                              if role.sde.review and isinstance(role.sde.reviewer, str) else None),
                    pool=ReviewerPool(
                        configured=role.sde.reviewer, lookup=reviewer_for, store=reviewer_store, owner=name,
                        table=config.availability.file,
                        cooldown_seconds=config.availability.quota_cooldown_seconds, notify=_reviewer_switched,
                    ) if role.sde.review else None,
                    # An independently dispatched review always comes from a code-reviewer executor: the first one
                    # the role names, else the first one declared.
                    peer_reviewer=next((n for n in (*role.sde.candidates, *reviewers) if n in reviewers), None),
                    worktree_manager=wt_mgr,
                    inbox_checkout_map=inbox_checkout_map,
                    terminal=terminal(role),
                    tasks=tasks,
                    delivery=PRDelivery(delivery, deliveries) if delivery is not None else None,
                    live_peers=usage.peers,
                    memory=memory_access,
                    attempts=attempts,
                    remote=(daemon.runner.remote_development(project)
                            if daemon.runner is not None and project is not None and name in config.runner.sde.roles
                            else None),
                )
            built.update(_declarative_executors(project, None))
            return built

        executors_by_project: dict[str, dict[str, ExecutorPort]] = {}
        host_autonomous_executors: dict[str, dict[str, ExecutorPort]] = {}
        managed_host = ManagedNodeWorkspaces(daemon.db) if config.runner.autonomous.include_host_node else None
        for proj in config.projects.values():
            wt_mgr = OrcaWorktreeManager(
                workspace_store=daemon.workspaces,
                session_store=daemon.sessions,
                backend=proj.worktree_backend,
                create_terminal=proj.orca_create_terminal,
                usage=usage.blockers,
                node_owned=daemon.node_reclaimer.owns if managed_host and daemon.node_reclaimer else None,
                primary_inbox_id=proj.inbox_id,
                isolate_inboxes=proj.serves_multiple_inboxes,
                settle=attempts.settle,
            )
            wt_mgr_by_project[proj.name] = wt_mgr
            executors_by_project[proj.name] = {
                exec_name: LocalCLIExecutor(
                    host_mcp_profile=config.runtime.host_mcp_profile,
                    gitlab_merge_profile=config.runtime.gitlab_merge_profile,
                    worktree_manager=wt_mgr,
                    inbox_checkout_map=inbox_checkout_map,
                    templates=config.executors,
                    default_executor=exec_name,
                    orca_workspace=proj.worktree_backend == "orca",
                    terminal_bindings=terminal_bindings,
                    visible_runner=terminal_runner,
                )
                for exec_name in config.executors
            }
            if daemon.runner is not None:
                for exec_name in config.runner.executors:
                    executors_by_project[proj.name][exec_name] = daemon.runner.bridge(
                        exec_name, proj, host_slots=limiter)
            role_execs = _role_executors(
                wt_mgr,
                None if proj.terminal_backend == "orca" else f"project '{proj.name}' has terminal_backend = \"none\"",
                proj,
            )
            executors_by_project[proj.name].update(role_execs)
            executors_by_project[proj.name].update(bot_executors(config, proj))
            selected = config.runner.autonomous.selected
            if daemon.runner is not None and selected:
                if managed_host is not None:
                    host_autonomous_executors[proj.name] = node_project_executors(
                        config, proj, selected, roles=role_execs, worktrees=wt_mgr, visible=terminal_runner, managed=managed_host,
                    )
                for name in selected:
                    local = executors_by_project[proj.name].get(name)
                    role = config.roles.get(name)
                    template = config.executors.get(name)
                    bridge = daemon.runner.autonomous_bridge(
                        name, proj, local=local, legacy=local if isinstance(local, PreviousOwner) else None,
                        interactive=role.interactive if role else bool(template and template.orca_agent
                                                                       and proj.worktree_backend == "orca"),
                        reclaimer=daemon.node_reclaimer, readonly=name in config.workspace_free,
                        portable=name in config.workspace_free and not isinstance(local, WorkspaceRoute),
                        work_key_for=local.work_key_for if isinstance(local, WorkspaceRoute) else task_work_key,
                    )
                    if bridge is not None:
                        executors_by_project[proj.name][name] = bridge

        if (
            daemon.runner is not None
            and config.runner.autonomous.selected
            and config.runner.autonomous.include_host_node
            and managed_host is not None
            and host_autonomous_executors
        ):
            host_runner_id = config.runner.runner_id if config.runner.runner_id != "local" else "host"
            host_surface = "orca" if any(p.terminal_backend == "orca" for p in config.projects.values()) else "none"
            handle = daemon.runner

            def activate_host_node() -> None:
                handle.attach_host_autonomous_node(
                    AutonomousNodeDaemon(
                        runner_id=host_runner_id,
                        max_concurrent=config.runner.max_concurrent or config.runtime.max_concurrency,
                        executors_by_project=host_autonomous_executors, workspace_free=config.workspace_free,
                        worktree_backend=config.runner.worktree_backend,
                        interactive_surface=host_surface,
                        reclaim_handler=managed_host.reclaim,
                        state_dir=(Path(config.runner.state_dir) if config.runner.state_dir else
                                   Path(config.runtime.db_path).resolve().parent / "runner"),
                    )
                )

            if stage_host_node:
                daemon.activate_host_node = activate_host_node
            else:
                activate_host_node()

        default_mgr = OrcaWorktreeManager(
            workspace_store=daemon.workspaces,
            session_store=daemon.sessions,
            usage=usage.blockers,
            settle=attempts.settle,
        )
        fallback_executors: dict[str, ExecutorPort] = {
            exec_name: LocalCLIExecutor(
                host_mcp_profile=config.runtime.host_mcp_profile,
                gitlab_merge_profile=config.runtime.gitlab_merge_profile,
                worktree_manager=default_mgr,
                inbox_checkout_map=inbox_checkout_map,
                templates=config.executors,
                default_executor=exec_name,
            )
            for exec_name in config.executors
        }
        fallback_executors.update(_role_executors(default_mgr, "the inbox matches no [projects] entry"))
        # Only the agents that can work outside a project are registered for an inbox bound to a workdir.
        bound_executors: dict[str, dict[str, ExecutorPort]] = {
            bound.rule.pattern: {
                exec_name: LocalCLIExecutor(
                    host_mcp_profile=config.runtime.host_mcp_profile,
                    gitlab_merge_profile=config.runtime.gitlab_merge_profile,
                    worktree_manager=default_mgr,
                    inbox_checkout_map=inbox_checkout_map,
                    templates=config.executors,
                    default_executor=exec_name,
                    bound_workdir=bound.workdir,
                    readonly=bound.readonly,
                )
                for exec_name in config.executors
            }
            for bound in config.runtime.inbox_bindings
        }
        for bound in config.runtime.inbox_bindings:
            for name in bound.binding.agents:
                if name in config.roles:
                    bound_executors[bound.rule.pattern][name] = _bound_steward(config.roles[name], bound)
            bound_executors[bound.rule.pattern].update(_declarative_executors(None, bound))
            if not bound.readonly and bound.rule.literal is not None:
                daemon.partitions.register(bound.rule.literal, bound.workdir)

        def _manager_for(inbox_id: str | None, work_key: str) -> OrcaWorktreeManager:
            if inbox_id is not None:
                project = router.resolve(inbox_id)
            else:
                record = daemon.workspaces.get(work_key)
                checkout = Path(record.repo_checkout).resolve() if record is not None else None
                project = next((p for p in config.projects.values() if Path(p.checkout).resolve() == checkout), None)
            return wt_mgr_by_project[project.name] if project is not None else default_mgr

        def _sweep_target(record: WorkspaceRecord) -> SweepTarget | None:
            # Only worktrees under a configured project's checkout; anything else is left to a person.
            checkout = Path(record.repo_checkout).resolve()
            project = next((p for p in config.projects.values() if Path(p.checkout).resolve() == checkout), None)
            if project is None:
                return None
            return SweepTarget(manager=wt_mgr_by_project[project.name], delivery=project.delivery,
                               inbox_id=record.inbox_id or project.inbox_id)

        if config.runtime.worktree_sweep_interval_seconds > 0:
            daemon.worktree_sweeper = WorktreeReclaimSweeper(
                workspaces=daemon.workspaces, deliveries=deliveries, outbox=daemon.outbox, target_for=_sweep_target,
            )
            daemon.worktree_sweep_interval_seconds = config.runtime.worktree_sweep_interval_seconds

        def _route(inbox_id: str) -> InboxRoute | None:
            # None means nothing may be forwarded there: no project, two projects, or no memory partition of that name.
            try:
                check_inbox_id(inbox_id)
                project = router.resolve(inbox_id)
            except (ValueError, AmbiguousProjectMatch):
                return None
            if project is not None:
                return in_project_route(inbox_id)
            bound = config.runtime.workdir_binding(inbox_id)
            return replace(bound.route(), forward_to=targets.allowed(inbox_id, bound.forward_to)) if (
                bound is not None) else None

        # One per config generation, so a held event is logged once each time it enters the wait.
        unmatched_hold = UnmatchedProjectHold(daemon.sessions)
        workdir_holds = {b.rule.pattern: MissingWorkdirHold(daemon.sessions, b.workdir)
                         for b in config.runtime.inbox_bindings}

        def _receipt_hold(event: Event) -> str | None:
            return receipt_hold(event, daemon.sessions)

        def _cli_route(inbox_id: str) -> LimitRoute:
            project = router.resolve(inbox_id)
            if project is None:
                bound = config.runtime.workdir_binding(inbox_id)
                if bound is None:
                    return LimitRoute(hold=unmatched_hold)
                return LimitRoute(binding=bound.binding, hold=workdir_holds[bound.rule.pattern])
            # Only project registries bridge the [runner] executors, so only there do they run on relay nodes.
            return LimitRoute(project=project.name, default_executor=project.default_agent,
                              binding=project.route(inbox_id).binding, remote=limits.remote_executors,
                              hold=_receipt_hold if config.runner.autonomous.selected else None)

        origin = event_origin_for(entrances)
        limit_keys = LimitKeyResolver(
            inbox=daemon.inbox, sessions=daemon.sessions, open_runs=daemon.open_runs, route=_cli_route,
            global_default_executor=config.runtime.default_agent,
            drivers={name: agent.executor for name, agent in config.agents.items()},
        )

        digest_at = config.runtime.approval_digest_at
        _next_digest = (lambda: next_digest_at(digest_at, datetime.now(UTC))) if digest_at is not None else None

        def _cli_worker_factory(inbox_id: str, worker_id: str) -> AgentWorker:
            # Both raise (InboxRefused by way of the pool, AmbiguousProjectMatch) before any lease, executor or
            # workspace exists for the inbox.
            check_inbox_id(inbox_id)
            project = router.resolve(inbox_id)
            bound = config.runtime.workdir_binding(inbox_id) if project is None else None
            if project is not None:
                executors = executors_by_project[project.name]
            else:
                executors = bound_executors[bound.rule.pattern] if bound is not None else fallback_executors
            wt_mgr = wt_mgr_by_project[project.name] if project is not None else default_mgr
            reclaim = worktree_reclaimer(wt_mgr, outbox=daemon.outbox, inbox_id=inbox_id,
                                         delivery=project.delivery if project is not None else None,
                                         deliveries=deliveries, node_reclaim=daemon.node_reclaimer)
            return AgentWorker(
                worker_id=worker_id,
                receipt_transaction=daemon.db.transaction,
                inbox=daemon.inbox,
                timers=daemon.timers,
                memory=daemon.partitions.memory_for(inbox_id),
                permissions=gate(inbox_id, None),
                agent_permissions=lambda agent: gate(inbox_id, agent),
                outbox=daemon.outbox,
                executors=executors,
                project_default_executor=project.default_agent if project is not None else None,
                global_default_executor=config.runtime.default_agent,
                routes=_route,
                origin=origin,
                on_forward=daemon.pool.wake,
                on_worktree_reclaim=reclaim,
                hold=executor_quota_hold(inbox_id, pool=daemon.pool, limits=limits, keys=limit_keys,
                                         route=_cli_route(inbox_id)),
                on_batch_start=batch_counter(daemon.pool, limit_keys),
                run_start_listener=daemon.gdrive_result_writer,
                open_runs=daemon.open_runs,
                run_ledger=daemon.ledger.recorder if daemon.ledger is not None else None,
                code_version=__version__,
                lock=daemon.lock,
                sessions=daemon.sessions,
                new_event_policy=config.runtime.new_event_policy,
                reject_approval=_reject_approval, next_digest=_next_digest,
                readmit=daemon.handler.readmit,
            )

        def _cli_on_reports(reports: list[RunReport]) -> None:
            if daemon.gdrive_result_writer is None:
                return
            for rep in reports:
                daemon.gdrive_result_writer.handle_run_report(rep)

        def _cli_on_failed(inbox_id: str) -> None:
            if daemon.gdrive_result_writer is None:
                return
            _report_failed_events(daemon.inbox, daemon.gdrive_result_writer, inbox_id)

        daemon.pool = AsyncWorkerPool(
            worker_factory=_cli_worker_factory,
            max_concurrency=config.runtime.max_concurrency,
            limits=limits,
            limit_keys=limit_keys,
            limiter=limiter,
            on_run_reports=_cli_on_reports if daemon.gdrive_result_writer is not None else None,
            on_inbox_failed=_cli_on_failed if daemon.gdrive_result_writer is not None else None,
            pending_inboxes=startup_inboxes(daemon.inbox, daemon.open_runs),
        )
        daemon.handler = EventHandler(inbox=daemon.inbox, on_wake=daemon.pool.wake)
        daemon.scheduler = TimerScheduler(
            timers=daemon.timers,
            inbox=daemon.inbox,
            on_wake=daemon.pool.wake,
        )
        daemon.mcp_server = MCPServerAdapter(
            handler=daemon.handler,
            sessions=daemon.sessions,
            workspaces=daemon.workspaces,
            lock=daemon.lock,
            inbox=daemon.inbox,
            worktree_manager=default_mgr,
            outbox=daemon.outbox,
            bearer_token=mcp_token,
            worktree_manager_for=_manager_for,
            ledger=daemon.ledger,
            memory=MemoryControlPlane(memory_hub, daemon.ledger),
            deliveries=deliveries,
            usage=usage,
            node_reclaim=daemon.node_reclaimer,
        )

    # A Steward at the main inbox is who triages; a project without one keeps taking events where they are sent.
    triaged = frozenset(p.inbox_id for p in config.projects.values()
                        if p.route(p.inbox_id, config.runtime.default_agent).steward_inbox)
    for untriaged in sorted(p.name for p in config.projects.values() if p.inbox_id not in triaged):
        print(f"[intake] project {untriaged!r}: no Steward at its main inbox, so events from outside are queued "
              "where they are sent", file=sys.stderr, flush=True)

    def _intake_route(inbox_id: str) -> InboxRoute | None:
        route = in_project_route(inbox_id)
        return route if route is not None and route.main_inbox in triaged else None

    # The Steward of each entrance: a main inbox that triages, and the inbox of a project group.
    stewards = {p.inbox_id: resolve_agent_id(None, None, p.route(p.inbox_id).binding, p.default_agent,
                                             config.runtime.default_agent)
                for p in config.projects.values() if p.inbox_id in triaged}
    for group_inbox in grouped:
        if (route := _intake_route(group_inbox)) is not None:
            owner = config.projects[route.project]
            stewards[group_inbox] = resolve_agent_id(None, None, route.binding, owner.default_agent,
                                                     config.runtime.default_agent)

    def _admit(event: Event) -> Event:
        group_message = event.source.strip().lower() == f"{SWITCHBOARD_SOURCE_PREFIX}feishu"
        # A group's own messages stay with its Steward: its people reach other agents only through it.
        placed = event if group_message and event.inbox_id in grouped else admit(
            event, routes=_intake_route, sessions=daemon.sessions, inbox=daemon.inbox)
        if (placed.inbox_id != event.inbox_id and placed.inbox_id in grouped and group_message
                and entrances.admits(placed) is None):
            # A group's inbox takes no other chat's messages, nor its own unlisted people's, and the inbox it was sent
            # to takes no new task: nothing in the project takes it.
            raise IntakeRefused(f"{placed.inbox_id!r}, where {event.inbox_id!r} takes its new work from, is a project "
                                "group's inbox and takes no message from this chat or person")
        steward = stewards.get(placed.inbox_id)
        return for_triage(placed, steward) if steward is not None else placed

    # Events from outside go to an entrance of their project, or straight to the open task their key names.
    daemon.handler.triage(_admit, INTAKE_KEYS)
    # Another host cannot speak for a group's people, nor put anything else into the inbox their group is bound to.
    daemon.handler.keep_local(
        lambda inbox_id: inbox_id in grouped
        or ((bound := config.runtime.workdir_binding(inbox_id)) is not None and bound.system_tools)
    )
    # C3: an inbox of a project with a group takes a decision only from its approvers' own Feishu click.
    daemon.handler.reserve_approvals(entrances.deciders)
    if resolved_gdrive_client is not None:
        daemon.gdrive_poller = DriveTaskPoller(
            daemon.handler,
            client=resolved_gdrive_client,
            default_inbox_id=config.gdrive.default_inbox_id,
            root_folder_id=config.gdrive.root_folder_id or None,
            pending_folder_id=config.gdrive.pending_folder_id or None,
            in_progress_folder_id=config.gdrive.in_progress_folder_id or None,
            done_folder_id=config.gdrive.done_folder_id or None,
            failed_folder_id=config.gdrive.failed_folder_id or None,
            sessions=daemon.sessions,
        )

    if isinstance(switchboard, SwitchboardRelayLink):
        daemon.relay_disconnected_for = switchboard.agent.disconnected_for
    if switchboard is not None and attach:
        attach_switchboard(daemon, switchboard, config.switchboard.consumer_id, entrances)

    coordinator: CloseoutCoordinator | None = None
    if collaboration is not None:
        daemon.collaboration = collaboration
        coordinator = mount_collaboration(daemon, collaboration, config, router)

    if opened_hub:
        # Last, so settings refused above leave no listener behind. A reload passes the running hub, whose service goes
        # on; its settings cannot change without a restart.
        if collaboration is not None and coordinator is not None:
            # It keeps this generation's handler, whose wakes a reload forwards to the pool in force.
            collaboration.hub_server = open_collaboration_hub(
                config.collaboration, collaboration, coordinator, hub=memory_hub, ledger=daemon.ledger
            )
        try:
            daemon.memory_http = open_memory_http(config.memory_hub.http, memory_hub)
        except BaseException:
            if collaboration is not None:
                collaboration.close()
            raise
    if attach:
        daemon.timers.reconcile(config.timers)
    return daemon


def mount_collaboration(
    daemon: AlwaysOnDaemon, runtime: CollaborationRuntime, config: HibernautConfig, router: ProjectRouter[ProjectConfig]
) -> CloseoutCoordinator:
    keys = {key for p in router.projects if (key := project_memory_key(p.inbox_id)) is not None}
    coordinator = ProjectCloseoutCoordinator(
        runtime.closeouts,
        chief=ChiefOfStaffInboxSink(daemon.handler.queue, config.collaboration.chief_inbox),
        taskboard=TaskboardFollowUpSink(runtime.taskboard) if runtime.taskboard is not None else None,
        memory=runtime.memory_sink,
        knows_project=keys.__contains__,
    )
    assert daemon.mcp_server is not None
    daemon.mcp_server.mount_collaboration(CollaborationControlPlane(
        roles=runtime.role_store,
        pool=runtime.pool,
        closeout=coordinator,
        drafted={(e.plan.project_key, e.plan.role_id): e.plan for p in router.projects for e in p.expert_bindings},
        budget_chars=config.collaboration.expert_budget_chars,
    ))
    return coordinator


def companion_config(config: HibernautConfig, environ: Mapping[str, str]) -> HibernautConfig:
    # The stdio MCP companion runs no agent, so it opens no runner, and the HTTP services belong to the daemon.
    link = config.collaboration
    taskboard = link.taskboard if environ.get(link.taskboard.token_env, "").strip() else CollaborationTaskboardConfig()
    return replace(
        config, runner=RunnerLinkConfig(), memory_hub=replace(config.memory_hub, http=MemoryHTTPConfig()),
        collaboration=replace(link, hub=CollaborationHubConfig(), taskboard=taskboard),
    )


def take_switchboard_secrets(environ: MutableMapping[str, str] | None = None) -> dict[str, str]:
    # Executor subprocesses inherit os.environ; moving the Switchboard tokens out keeps them away from agents.
    env = os.environ if environ is None else environ
    return {name: env.pop(name) for name in [n for n in env if n.startswith(SWITCHBOARD_SECRET_PREFIX)]}


def switchboard_bus(handle: SwitchboardHandle) -> SwitchboardBus:
    return handle.bus if isinstance(handle, Switchboard) else handle


def start_switchboard(
    link: SwitchboardLinkConfig,
    *,
    environ: MutableMapping[str, str] | None = None,
    audit: AuditSinkPort | None = None,
) -> SwitchboardHandle | None:
    # audit reaches only the in-process Switchboard (Stage A); a relay's audits stay with the remote hub.
    if not link.enabled:
        # Nothing connects, yet the tokens still leave the environment that executors and delivery checks inherit
        # (a shadow hb on Linux must not hand production tokens to its agents). Changing [switchboard] needs a restart.
        take_switchboard_secrets(environ)
        return None
    credentials = EnvCredentialBroker(take_switchboard_secrets(environ))
    if link.mode == "relay":
        return open_switchboard_relay(link, credentials)
    assert link.config_path is not None
    board = build_switchboard(load_switchboard_config(link.config_path), credentials=credentials, audit=audit)
    board.start()
    print(f"[hibernaut] [switchboard] in-process switchboard listening on {board.http.base_url}", file=sys.stderr, flush=True)
    return board


def open_switchboard_relay(link: SwitchboardLinkConfig, credentials: EnvCredentialBroker) -> SwitchboardRelayLink:
    assert link.relay_url is not None and link.mcp_url is not None
    missing = [
        name
        for name, channel in ((SWITCHBOARD_RELAY_TOKEN_ENV, "relay"), (SWITCHBOARD_MCP_TOKEN_ENV, "mcp"))
        if not credentials.issue_ephemeral(channel)
    ]
    if missing:
        raise ValueError(f'switchboard.mode = "relay" needs {" and ".join(missing)} in the environment')
    for url in (link.relay_url, link.mcp_url):
        parsed = urlparse(url)
        if parsed.scheme in ("ws", "http") and parsed.hostname not in _LOOPBACK_HOSTS:
            print(
                f"[hibernaut] [switchboard] WARNING: {url} is not TLS; the relay and MCP tokens travel in clear text.",
                file=sys.stderr,
                flush=True,
            )
    context = ssl.create_default_context(cafile=link.ca_file) if link.ca_file else None
    # The agent connects when build_daemon_from_config subscribes, so no push arrives before ingest is wired.
    relay = SwitchboardRelayLink(
        relay_url=link.relay_url,
        mcp_url=link.mcp_url,
        consumer_id=link.consumer_id,
        credentials=credentials,
        ssl_context=context,
    )
    print(
        f"[hibernaut] [switchboard] relay mode: receiving from {link.relay_url}, reporting to {link.mcp_url}",
        file=sys.stderr,
        flush=True,
    )
    return relay


def ledger_runs(ledger: RunLedger | None) -> Callable[[str], RunSummary | None] | None:
    if ledger is None:
        return None

    def latest(event_id: str) -> RunSummary | None:
        found = ledger.store.list_runs(event_id=event_id, limit=1)
        if not found:
            return None
        run = found[0]
        return RunSummary(result=run.outcome_kind, error=run.error_summary or "", seconds=run.duration_ms / 1000)

    return latest


def group_entrances(config: HibernautConfig) -> GroupEntrances:
    router = ProjectRouter(config.projects.values())
    # Every project an inbox matches: the entrances refuse every approval of an inbox matching two.
    return GroupEntrances(config.feishu_groups,
                          projects_of=lambda inbox_id: [p.name for p in router.matching(inbox_id)])


def attach_switchboard(
    daemon: AlwaysOnDaemon, board: SwitchboardHandle, consumer_id: str, groups: GroupEntrances | None = None,
) -> SwitchboardInboundBridge:
    # Subscribing again replaces the previous handler, so a config reload re-points delivery at the new daemon.
    bridge = SwitchboardInboundBridge(daemon.handler, groups=groups or GroupEntrances(),
                                      pr_wait=SQLiteDeliveryStore(daemon.db).pr_wait, queue=daemon.handler.queue)
    switchboard_bus(board).subscribe(consumer_id, bridge.handle_canonical_event)
    daemon.switchboard_bridge = bridge
    return bridge


async def serve_configured(
    path: Path,
    config: HibernautConfig,
    daemon: AlwaysOnDaemon,
    stop: asyncio.Event,
    *,
    force_stop: asyncio.Event | None = None,
    demo: bool = False,
    switchboard: SwitchboardHandle | None = None,
    reload_interval: float = 1.0,
    outbox_interval_seconds: float = 1.0,
    listeners: ListenerHandover | None = None,
) -> None:
    # A reload never waits for Runs in progress: the listener stays up and takes the new handler, services restart
    # within one tick, and the old worker pool is retired (no new claims) while its last Runs finish in the
    # background. worker_leases keeps the old and new pools off the same inbox. A stop follows the same principle:
    # see drain_pools().
    address = (config.channels.host, config.channels.port)
    server = (
        listeners.server(address, daemon.http_handler())
        if listeners is not None
        else WebhookHTTPServer(address, daemon.http_handler())
    )
    reloads = daemon.reloads
    reloads.watch(path)
    changes = config_changes(path, stop, interval=reload_interval, reloads=reloads)

    version = reloads.latest

    def refuse(reason: str) -> None:
        print(f"[config] {reason}", file=sys.stderr, flush=True)
        reloads.settle(version, reason)

    # The runner outlives the task group, which ends with the last Run of every generation.
    async with _memory_served(daemon.memory_access), _running_runner(daemon.runner), asyncio.TaskGroup() as tasks:
        # Shared across config-reload generations so retired Runs keep occupying slots until they finish.
        shared_limiter = daemon.pool.limiter
        generation = _Generation.start(daemon, tasks, outbox_interval_seconds=outbox_interval_seconds, halt=stop)
        # Every generation whose pool may still hold Runs: the current one and those retired by reloads.
        generations = [generation]
        server_thread = _serve_in_thread(server)

        def wake_current(inbox_id: str) -> None:
            generation.daemon.pool.wake(inbox_id)

        try:
            async for candidate in changes:
                version = reloads.latest
                if candidate == config:
                    reloads.settle(version)
                    continue
                if (candidate.runtime.db_path, candidate.runtime.memory_root, candidate.runtime.ledger_db_path) != (
                    config.runtime.db_path,
                    config.runtime.memory_root,
                    config.runtime.ledger_db_path,
                ):
                    refuse("Storage path changes require a restart.")
                    continue
                if candidate.switchboard != config.switchboard:
                    refuse("[switchboard] changes require a restart.")
                    continue
                if replace(candidate.runner, executors=()) != replace(config.runner, executors=()):
                    refuse("[runner] changes require a restart.")
                    continue
                if remote_agent_limits(candidate) != remote_agent_limits(config):
                    # Runs in flight were admitted and counted under the old limit.
                    refuse("max_concurrency changes of agents sent to relay nodes require a restart.")
                    continue
                if candidate.memory_hub != config.memory_hub:
                    refuse("[memory_hub] changes require a restart.")
                    continue
                if candidate.collaboration != config.collaboration:
                    refuse("[collaboration] and [experts] changes require a restart.")
                    continue
                address = (candidate.channels.host, candidate.channels.port)
                next_server: WebhookHTTPServer | None = None
                try:
                    replacement = build_daemon_from_config(
                        candidate,
                        database=daemon.db,
                        demo=demo,
                        switchboard=switchboard,
                        ledger=daemon.ledger,
                        runner=daemon.runner,
                        stage_host_node=True,
                        limiter=shared_limiter,
                        memory_hub=daemon.memory_hub,
                        collaboration=daemon.collaboration,
                        forward_targets=daemon.forward_targets,
                        memory_access=daemon.memory_access,
                        reloads=reloads,
                        attach=False,
                    )
                    handler = replacement.http_handler()
                    if address != (config.channels.host, config.channels.port):
                        next_server = WebhookHTTPServer(address, handler)
                except (OSError, ValueError, OverflowError) as exc:
                    if reloads.on_disk(version):
                        refuse(f"Cannot activate settings ({type(exc).__name__}); keeping current settings.")
                    continue
                finally:
                    # Building it applies the candidate's to the shared hub, but the current settings are in force still.
                    if daemon.memory_hub is not None:
                        daemon.memory_hub.is_projectless = projectless_inboxes(config)

                # Stop the old services first so two dispatchers never send the same Outbox row.
                await generation.stop_services()
                # An editor knows no lock. Nothing is awaited from here until the version is settled.
                if not reloads.on_disk(version):
                    print(f"[config] {path} changed again before it was in force; reading it again.",
                          file=sys.stderr, flush=True)
                    generation.start_services(tasks, outbox_interval_seconds=outbox_interval_seconds, halt=stop)
                    if next_server is not None:
                        next_server.server_close()
                    continue

                if daemon.memory_hub is not None:
                    daemon.memory_hub.is_projectless = projectless_inboxes(candidate)
                if replacement.runner is not None:
                    replacement.runner.apply(candidate)
                    replacement.runner.attach_notice_outbox(replacement.outbox)
                    if replacement.node_reclaimer is not None:
                        replacement.runner.attach_node_reclaim(replacement.node_reclaimer)
                if replacement.activate_host_node is not None:
                    replacement.activate_host_node()
                if replacement.forward_targets is not None:
                    replacement.forward_targets.activate(candidate)
                if replacement.memory_access is not None:
                    replacement.memory_access.activate(replacement.partitions.memory_for, permission_scope(candidate))
                replacement.timers.reconcile(candidate.timers)
                previous = generation
                # Apply the new caps only after activation succeeds; retired Runs stay counted in shared_limiter.
                shared_limiter.reconfigure(candidate.runtime.max_concurrency, concurrency_limits(candidate))
                generation = _Generation.start(replacement, tasks, outbox_interval_seconds=outbox_interval_seconds,
                                               halt=stop)
                generations = [g for g in generations if g.runs is not None and not g.runs.done()] + [generation]
                if switchboard is not None:
                    attach_switchboard(replacement, switchboard, candidate.switchboard.consumer_id,
                                       group_entrances(candidate))
                # From here every wake reaching the old pool, from its in-flight requests or released leases,
                # is forwarded to the new one.
                previous.retire_pool(wake_current)
                replaced_listener: tuple[WebhookHTTPServer, threading.Thread] | None = None
                if next_server is None:
                    server.RequestHandlerClass = handler
                else:
                    replaced_listener = server, server_thread
                    server, server_thread = next_server, _serve_in_thread(next_server)
                daemon, config = replacement, candidate
                reloads.settle(version)
                if replaced_listener is not None:
                    # Accepted requests finish against the old adapters before the old listener closes.
                    await _close_server(*replaced_listener)
                print(f"[config] Reloaded {path}", file=sys.stderr, flush=True)
        finally:
            reloads.watch(None)
            await changes.aclose()
            # A stop drains first: ingress and services keep running until every pool, retired or current, has
            # finished its Runs; only then do the listener (after its accepted requests) and the services close.
            await drain_pools(
                [g.daemon.pool for g in generations],
                [g.runs for g in generations if g.runs is not None],
                force_stop,
            )
            for g in generations:
                g.pool_stop.set()
            await _close_server(server, server_thread, release=listeners.release if listeners is not None else None)
            await generation.stop_services()


@dataclass
class _Generation:
    daemon: AlwaysOnDaemon
    services: asyncio.Task[None]
    services_stop: asyncio.Event
    pool_stop: asyncio.Event
    runs: asyncio.Task[None] | None

    @classmethod
    def start(
        cls,
        daemon: AlwaysOnDaemon,
        tasks: asyncio.TaskGroup,
        *,
        outbox_interval_seconds: float,
        halt: asyncio.Event | None = None,
    ) -> _Generation:
        services_stop = asyncio.Event()
        pool_stop = asyncio.Event()
        daemon.pool.bind(asyncio.get_running_loop())
        runs = None if daemon.ingest_only else tasks.create_task(daemon.pool.run_forever(pool_stop))
        services = tasks.create_task(
            daemon.run_services(services_stop, outbox_interval_seconds=outbox_interval_seconds, halt=halt)
        )
        return cls(daemon, services, services_stop, pool_stop, runs)

    def start_services(
        self, tasks: asyncio.TaskGroup, *, outbox_interval_seconds: float, halt: asyncio.Event | None = None
    ) -> None:
        self.services_stop = asyncio.Event()
        self.services = tasks.create_task(
            self.daemon.run_services(self.services_stop, outbox_interval_seconds=outbox_interval_seconds, halt=halt)
        )

    async def stop_services(self) -> None:
        self.services_stop.set()
        await self.services

    def retire_pool(self, handoff: Callable[[str], None]) -> None:
        # Ingest-only pools are retired too: requests begun on their handler may append (and wake) after the swap.
        self.daemon.pool.retire(handoff)


def _serve_in_thread(server: WebhookHTTPServer) -> threading.Thread:
    thread = threading.Thread(target=server.serve_forever, kwargs={"poll_interval": 0.02}, daemon=True)
    thread.start()
    return thread


async def _close_server(
    server: WebhookHTTPServer,
    thread: threading.Thread,
    *,
    release: Callable[[WebhookHTTPServer], None] | None = None,
) -> None:
    await asyncio.to_thread(server.shutdown)
    if release is not None:
        # Waits for the supervisor's ack; services still run on the loop until stop_services().
        await asyncio.to_thread(release, server)
    server.server_close()
    thread.join()


def main() -> None:
    if sys.argv[1:2] == ["host-mcp"]:
        from agent_runtime.app.host_mcp import main as host_mcp_main

        host_mcp_main(sys.argv[2:])
        return
    parser = argparse.ArgumentParser(description="Hibernaut multi-inbox Always-on Agent daemon")
    parser.add_argument("--config", default=None, help="Path to hibernaut.toml")
    parser.add_argument("--check", action="store_true", help="Validate --config and exit")
    parser.add_argument(
        "--demo",
        action="store_true",
        help="Explicitly allow RuleBasedDemoLLM when starting with --config",
    )
    parser.add_argument(
        "--mcp-stdio",
        action="store_true",
        help="Run Hibernaut MCP Server over stdio (JSON-RPC 2.0 lines)",
    )
    parser.add_argument("--db", default="./hibernaut.db")
    parser.add_argument("--memory-root", default="./agent_memory")
    parser.add_argument("--workers", type=int, default=4)
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=8080)
    parser.add_argument("--policy", choices=("defer", "fold", "interrupt"), default="defer")
    parser.add_argument("--mcp-token", default=None)
    parser.add_argument("--config-poll-interval", type=float, default=1.0)
    parser.add_argument("--outbox-interval", type=float, default=1.0)
    banner = f"Hibernaut {__version__}"
    parser.add_argument("--version", action="version", version=banner)
    args = parser.parse_args()

    if args.check:
        if not args.config:
            parser.error("--check requires --config")
        try:
            cfg = load_config(args.config)
        except (OSError, ValueError) as exc:
            print(f"{args.config}: {exc}", file=sys.stderr)
            raise SystemExit(1) from None
        bindings = len(cfg.runtime.inbox_bindings) + sum(len(p.inbox_bindings) for p in cfg.projects.values())
        print(f"OK projects={len(cfg.projects)} bindings={bindings} timers={len(cfg.timers)}")
        return

    # Before anything can start a subprocess: the descriptor numbers leave os.environ here.
    listeners = ListenerHandover.from_environ(os.environ)
    board: SwitchboardHandle | None = None
    cfg: HibernautConfig | None = None
    if args.config:
        reloads = ReloadStatus()
        cfg = load_config(args.config, reloads=reloads)
        ledger_path = run_ledger_path(cfg.runtime.db_path, cfg.runtime.ledger_db_path)
        # Opened before the Switchboard, whose in-process audits it records; the daemon owns and closes it.
        ledger = RunLedger(ledger_path) if ledger_path is not None else None
        # The stdio MCP companion runs beside a daemon that already owns the Switchboard port or relay
        # connection; a second relay agent with the same consumer_id would supersede the daemon's.
        board = (
            None
            if args.mcp_stdio
            else start_switchboard(cfg.switchboard, audit=ledger.switchboard_audit() if ledger is not None else None)
        )
        companion = companion_config(cfg, os.environ) if args.mcp_stdio else cfg
        daemon = build_daemon_from_config(
            companion, demo=args.demo, switchboard=board, ledger=ledger,
            attach=not args.mcp_stdio, reloads=reloads,
        )
        host = cfg.channels.host
        port = cfg.channels.port
    else:
        daemon = build_daemon(
            db_path=args.db,
            memory_root=args.memory_root,
            max_concurrency=args.workers,
            new_event_policy=args.policy,
            mcp_bearer_token=args.mcp_token,
        )
        host = args.host
        port = args.port

    if args.mcp_stdio:
        # Keep stdout clean for JSON-RPC 2.0 frames in stdio mode.
        assert daemon.mcp_server is not None
        listeners.close()
        try:
            daemon.mcp_server.serve_stdio(sys.stdin, sys.stdout)
        finally:
            daemon.close()
            if board is not None:
                board.stop()
        return

    print(banner, flush=True)

    async def _serve() -> None:
        stop_event = asyncio.Event()
        force_stop = asyncio.Event()

        def _on_stop_signal() -> None:
            # The first signal drains; a second one exits without waiting for Runs in progress.
            if stop_event.is_set():
                force_stop.set()
            stop_event.set()

        loop = asyncio.get_running_loop()
        for sig in (signal.SIGINT, signal.SIGTERM):
            try:
                loop.add_signal_handler(sig, _on_stop_signal)
            except NotImplementedError:
                pass
        try:
            if cfg is not None:
                await serve_configured(
                    Path(args.config),
                    cfg,
                    daemon,
                    stop_event,
                    force_stop=force_stop,
                    demo=args.demo,
                    switchboard=board,
                    reload_interval=args.config_poll_interval,
                    outbox_interval_seconds=args.outbox_interval,
                    listeners=listeners,
                )
            else:
                server = listeners.server((host, port), daemon.http_handler())
                try:
                    await daemon.run(
                        server=server,
                        stop_event=stop_event,
                        force_stop_event=force_stop,
                        outbox_interval_seconds=args.outbox_interval,
                    )
                finally:
                    listeners.release(server)
                    server.server_close()
        finally:
            listeners.close()
            # The relay closes while the database is still open: a push arriving until then is stored and acked,
            # and from the close on the hub keeps events for this consumer until the next daemon connects.
            if board is not None:
                board.stop()
            daemon.close()

    asyncio.run(_serve())


if __name__ == "__main__":
    main()
