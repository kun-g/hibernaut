from __future__ import annotations

import asyncio
import contextlib
import errno
import os
import socket
import ssl
import sys
from collections.abc import Callable, MutableMapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from agent_runtime.adapters.channels import ConsoleChannelAdapter
from agent_runtime.adapters.collaboration_bridge import (
    CloseoutMemorySink,
    CollaborationRuntime,
    HubState,
    ProjectProposalReviewer,
    TaskboardMCPClient,
)
from agent_runtime.adapters.executor_whitebox import (
    LLMBackend,
    RuleBasedDemoLLM,
    WhiteboxExecutor,
)
from agent_runtime.adapters.ledger_bridge import RunLedger
from agent_runtime.adapters.memory_bridge import ScopedMemoryHTTPServer
from agent_runtime.adapters.memory_fs import FileSystemMemoryAdapter, GovernedMemoryHub, open_role_store
from agent_runtime.adapters.permissions import AutoModePermissionAdapter
from agent_runtime.adapters.storage_sqlite import (
    SQLiteDatabase,
    SQLiteInboxAdapter,
    SQLiteLeaseLockAdapter,
    SQLiteOutboxAdapter,
    SQLiteSessionStoreAdapter,
    SQLiteTimerAdapter,
)
from agent_runtime.adapters.executor_cli.node_reclaim import NodeWorkspaceReclaimer
from agent_runtime.adapters.executor_cli.remote_dev import RemoteDevelopment
from agent_runtime.adapters.storage_sqlite.node_workspaces import SQLiteNodeWorkspaceStore
from agent_runtime.adapters.executor_cli.process import task_work_key
from agent_runtime.adapters.autonomous_bridge import AutonomousRunnerBridge, PreviousOwner
from agent_runtime.adapters.autonomous_node import AutonomousNodeDaemon
from agent_runtime.adapters.runner_bridge import HostSlots, RunnerExecutorBridge
from agent_runtime.app.config import (
    CollaborationConfig,
    HibernautConfig,
    MemoryHTTPConfig,
    ProjectConfig,
    RunnerLinkConfig,
    runner_driver,
)
from agent_runtime.core.models import Event, SessionRef
from agent_runtime.core.ports import ChannelPort, ExecutorPort, RunCapabilities
from agent_runtime.engine import (
    AgentWorker,
    EventHandler,
    OutboxDispatcher,
    TimerScheduler,
)
from collaboration import CloseoutCoordinator, CloseoutStore, CollaborationHubServer, ExpertPoolRegistry
from collaboration.suggestions import SuggestionStore
from memory_hub import AuthPrincipal, MemoryHubConfig, StaticTokenAuth
from runner.agent_service import agent_driver
from runner.cli_drivers import CLIDriver
from runner.config import NamespacePolicy, ProjectCheckout, RunnerConfig
from runner.daemon import RunnerDaemon
from runner.protocol import RunnerPort
from runner.registry import WorkspaceAffinityStore
from runner.transport.auth import read_relay_token
from runner.transport.in_process import InProcessRunnerClient
from runner.transport.relay_hub import RelayNode, RunnerRelayHub
from runner.workspace_guard import workspace_read_refusal

RUNNER_CALLER_ID = "hibernaut"
RUNNER_NAMESPACE = "hb"
_LOOPBACK_ADDRESSES = frozenset({"127.0.0.1", "::1"})
_BIND_RETRY_SECONDS = 15.0


@dataclass
class AgentRuntimeApp:
    db: SQLiteDatabase
    handler: EventHandler
    worker: AgentWorker
    scheduler: TimerScheduler
    dispatcher: OutboxDispatcher
    memory: FileSystemMemoryAdapter
    timers: SQLiteTimerAdapter
    outbox: SQLiteOutboxAdapter
    channel: ChannelPort

    def close(self) -> None:
        self.db.close()


def build_runtime(
    *,
    db_path: str | Path = ":memory:",
    memory_dir: str | Path = "./agent_memory",
    worker_id: str = "worker-1",
    llm: LLMBackend | None = None,
    channel: ChannelPort | None = None,
    min_outbox_interval_seconds: float = 0.0,
) -> AgentRuntimeApp:
    db = SQLiteDatabase(db_path)
    inbox = SQLiteInboxAdapter(db)
    timers = SQLiteTimerAdapter(db)
    outbox = SQLiteOutboxAdapter(db)
    lock = SQLiteLeaseLockAdapter(db)
    sessions = SQLiteSessionStoreAdapter(db)
    memory = FileSystemMemoryAdapter(memory_dir)
    permissions = AutoModePermissionAdapter()
    resolved_channel: ChannelPort = channel if channel is not None else ConsoleChannelAdapter()

    def _send_email_tool(args: dict[str, Any], _caps: RunCapabilities) -> str:
        return f"Email sent to {args.get('to')} (subject={args.get('subject')})"

    def _fetch_status_tool(args: dict[str, Any], _caps: RunCapabilities) -> str:
        return f"status=healthy args={args}"

    executor = WhiteboxExecutor(
        llm=llm if llm is not None else RuleBasedDemoLLM(),
        tools={
            "send_email": _send_email_tool,
            "fetch_status": _fetch_status_tool,
        },
    )

    worker = AgentWorker(
        worker_id=worker_id,
        receipt_transaction=db.transaction,
        inbox=inbox,
        timers=timers,
        memory=memory,
        permissions=permissions,
        outbox=outbox,
        executor=executor,
        lock=lock,
        sessions=sessions,
    )
    handler = EventHandler(inbox=inbox)
    scheduler = TimerScheduler(timers=timers, inbox=inbox)
    dispatcher = OutboxDispatcher(
        outbox=outbox,
        channel=resolved_channel,
        min_interval_seconds=min_outbox_interval_seconds,
    )

    return AgentRuntimeApp(
        db=db,
        handler=handler,
        worker=worker,
        scheduler=scheduler,
        dispatcher=dispatcher,
        memory=memory,
        timers=timers,
        outbox=outbox,
        channel=resolved_channel,
    )


class RunnerHandle:
    # One per process and shared by every config generation: a reload hands it on, so the Runs of a retired pool and of
    # the next one go through the same daemon or hub.
    def __init__(
        self, link: RunnerLinkConfig, port: RunnerPort, fallback: RunnerPort | None = None, *, nodes: bool = False,
    ) -> None:
        self._link = link
        self._port = port
        self._fallback = fallback
        # Runs may land on different machines (relay nodes, this host's fallback).
        self._nodes = nodes
        self._closed = False
        self.started = False
        self._node_workspaces: SQLiteNodeWorkspaceStore | None = None

    @property
    def address(self) -> tuple[str, int] | None:
        return None

    def bridge(
        self, executor_id: str, project: ProjectConfig, *, host_slots: HostSlots | None = None,
    ) -> RunnerExecutorBridge:
        return RunnerExecutorBridge(
            runner=self._port,
            executor_id=executor_id,
            project_key=project.name,
            timeout_seconds=self._link.timeout_seconds,
            # Every executor here is a coding CLI; its calls go to the PermissionPort of the Run's worker.
            executor_calls_tools=True,
            authorize_tools=True,
            node_wait_seconds=self._link.node_wait_seconds,
            readonly=self._link.readonly_only,
            fallback=self._fallback,
            fallback_runner_id=self._link.runner_id if self._fallback is not None else None,
            session_owners=self._nodes,
            host_slots=host_slots if self._fallback is not None else None,
        )

    def remote_development(self, project: ProjectConfig, *, resume: bool = False) -> RemoteDevelopment | None:
        # The development turns of the SDE roles in [runner.sde]: on writable relay nodes, never on this host.
        if not isinstance(self._port, RunnerRelayHub) or (not resume and not self._link.sde.roles):
            return None
        if project.delivery is None or not project.delivery.open_pr:
            # Nodes push hb/* and never open a PR themselves: only a project whose delivery pushes and opens PRs
            # develops on them.
            return None
        sde = self._link.sde
        return RemoteDevelopment(runner=self._port, executor_id=sde.executor, project_key=project.name,
                                 timeout_seconds=sde.timeout_seconds, node_wait_seconds=self._link.node_wait_seconds,
                                 bash=sde.bash, ledger=self._node_workspaces)

    @property
    def node_port(self) -> RunnerRelayHub | None:
        # The port to the writable relay nodes, when there are any.
        return self._port if isinstance(self._port, RunnerRelayHub) else None

    def attach_node_workspaces(self, store: SQLiteNodeWorkspaceStore) -> None:
        self._node_workspaces = store

    def attach_node_reclaim(self, reclaimer: NodeWorkspaceReclaimer) -> None:
        # Work held back for a node that was away goes out when it connects.
        if isinstance(self._port, RunnerRelayHub):
            self._port.on_node_online = reclaimer.node_online
            self._port.on_run_finished = reclaimer.wake
            self._port.on_workspace_write = reclaimer.register_write
            self._port.on_ready_workspaces = reclaimer.restore

    def autonomous_bridge(
        self, executor_id: str, project: ProjectConfig, *, interactive: bool = False, legacy: PreviousOwner | None = None,
        local: ExecutorPort | None = None, readonly: bool = False, portable: bool = False,
        work_key_for: Callable[[Sequence[Event], SessionRef | None], str] = task_work_key,
        reclaimer: NodeWorkspaceReclaimer | None = None,
    ) -> AutonomousRunnerBridge | None:
        if not self._nodes or executor_id not in self._link.autonomous.selected:
            return None
        auto = self._link.autonomous
        return AutonomousRunnerBridge(
            runner=self._port,
            executor_id=executor_id,
            project_key=project.name,
            delivery=project.delivery,
            on_workspace_finished=reclaimer.finished if reclaimer else None,
            legacy=legacy, local=local, readonly=readonly, portable=portable, work_key_for=work_key_for,
            thin=self.remote_development(project, resume=True) if legacy is not None else None,
            timeout_seconds=auto.timeout_seconds,
            node_wait_seconds=self._link.node_wait_seconds,
            node_wait_retry_seconds=auto.node_wait_retry_seconds,
            interactive=interactive,
        )

    def attach_notice_outbox(self, outbox: SQLiteOutboxAdapter) -> None:
        if isinstance(self._port, RunnerRelayHub):
            self._port.notice_sink = outbox.receive_reviewer_notice

    def attach_host_autonomous_node(self, daemon: AutonomousNodeDaemon) -> None:
        pass

    def apply(self, config: HibernautConfig) -> None:
        pass

    async def start(self) -> None:
        if not self.started:
            await self._open()
            self.started = True

    async def stop(self) -> None:
        # Called once the pools are done: by then every Run has ended and its process group is reaped.
        self.started = False
        if not self._closed:
            self._closed = True
            await self._close()

    async def _open(self) -> None:
        pass

    async def _close(self) -> None:
        pass


class InProcessRunnerHandle(RunnerHandle):
    def __init__(self, config: HibernautConfig) -> None:
        link = config.runner
        state_dir = _runner_dir(config, link.state_dir)
        self._daemon = RunnerDaemon(
            RunnerConfig(
                runner_id=link.runner_id,
                max_concurrent=link.max_concurrent or config.runtime.max_concurrency,
                worktree_backend=link.worktree_backend,
                interactive_surface="none",
                namespaces={
                    RUNNER_NAMESPACE: NamespacePolicy(
                        namespace=RUNNER_NAMESPACE, prefix=RUNNER_NAMESPACE, allowed_callers=(RUNNER_CALLER_ID,)
                    )
                },
                projects=_runner_projects(config),
                state_dir=state_dir,
                logs_dir=Path(link.logs_dir) if link.logs_dir else state_dir / "logs",
            ),
            drivers=_runner_drivers(config),
        )
        super().__init__(
            link,
            InProcessRunnerClient(self._daemon, caller_id=RUNNER_CALLER_ID, bound_namespace=RUNNER_NAMESPACE),
        )

    def apply(self, config: HibernautConfig) -> None:
        self._daemon.reconfigure(projects=_runner_projects(config), drivers=_runner_drivers(config),
                                 max_concurrent=config.runner.max_concurrent or config.runtime.max_concurrency)

    async def _close(self) -> None:
        self._daemon.close()


class RelayRunnerHandle(RunnerHandle):
    def __init__(self, config: HibernautConfig, environ: MutableMapping[str, str]) -> None:
        link = config.runner
        # Executor subprocesses inherit os.environ; moving the token out keeps it away from agents.
        token = environ.pop(link.token_env, "")
        nodes = {
            n.runner_id: RelayNode(token=read_relay_token(Path(n.token_file)),
                                   peers=frozenset({n.address}) if n.address else frozenset())
            for n in link.nodes
        }
        if nodes:
            token = ""
            if len({n.token for n in nodes.values()}) < len(nodes):
                raise ValueError("runner.nodes: two nodes hold the same token")
        elif link.token_file:
            token = read_relay_token(Path(link.token_file))
        if not token and not nodes:
            raise ValueError(f'runner.mode = "relay" needs {link.token_env} in the environment')
        affinity_db = Path(link.affinity_db_path) if link.affinity_db_path else _runner_dir(config, "") / "affinity.db"
        self._affinity = WorkspaceAffinityStore(affinity_db)
        tls: ssl.SSLContext | None = None
        if link.tls_cert_file:
            tls = ssl.create_default_context(ssl.Purpose.CLIENT_AUTH)
            tls.load_cert_chain(link.tls_cert_file, link.tls_key_file)
        self._hub = RunnerRelayHub(
            shared_token=token, nodes=nodes or None, affinity=self._affinity, ssl_context=tls,
            allowed_peers=link.allowed_peers or None,
        )
        self._address: tuple[str, int] | None = None
        self._bind_retry: asyncio.Task[None] | None = None
        self._host_autonomous: AutonomousNodeDaemon | None = None
        self._fallback_daemon = _fallback_daemon(config) if link.fallback_command else None
        fallback = (
            InProcessRunnerClient(self._fallback_daemon, caller_id=RUNNER_CALLER_ID, bound_namespace=RUNNER_NAMESPACE)
            if self._fallback_daemon is not None
            else None
        )
        super().__init__(link, self._hub, fallback, nodes=True)

    def attach_host_autonomous_node(self, daemon: AutonomousNodeDaemon) -> None:
        if self._host_autonomous is not None:
            self._host_autonomous.reconfigure_from(daemon)
            daemon.close()
            self._hub.refresh_local_node(self._host_autonomous.capabilities_sync().runner_id)
            return
        self._host_autonomous = daemon
        self._hub.register_local_node(daemon)

    def apply(self, config: HibernautConfig) -> None:
        if self._fallback_daemon is not None:
            self._fallback_daemon.reconfigure(projects=_runner_projects(config), drivers=_fallback_drivers(config),
                                              max_concurrent=config.runner.max_concurrent or _FALLBACK_CEILING)

    @property
    def address(self) -> tuple[str, int] | None:
        return self._address

    async def _open(self) -> None:
        try:
            await self._listen()
        except OSError:
            if not _address_missing(self._link.listen_host):
                raise
            # The private network's address is not up yet (boot, a restarting VPN client). Everything else starts now;
            # until the hub listens no node is online, so Runs wait node_wait_seconds and fall back or fail.
            print(f"[hibernaut] [runner] relay hub cannot listen on {self._link.listen_host} yet (address not on this "
                  f"host); retrying every {_BIND_RETRY_SECONDS:g}s", file=sys.stderr, flush=True)
            self._bind_retry = asyncio.create_task(self._listen_later())

    async def _listen(self) -> None:
        self._address = await self._hub.start(self._link.listen_host, self._link.listen_port)
        host, port = self._address
        scheme = "wss" if self._link.tls_cert_file else "ws"
        print(f"[hibernaut] [runner] relay hub listening on {scheme}://{host}:{port}/ws/runner", file=sys.stderr, flush=True)
        if host not in _LOOPBACK_ADDRESSES and not self._link.tls_cert_file:
            print(
                "[hibernaut] [runner] WARNING: the relay hub speaks plain ws; put TLS in front of it before nodes "
                "connect over a network.",
                file=sys.stderr,
                flush=True,
            )

    async def _listen_later(self) -> None:
        while True:
            await asyncio.sleep(_BIND_RETRY_SECONDS)
            try:
                await self._listen()
                return
            except OSError as exc:
                if not _address_missing(self._link.listen_host):
                    print(f"[hibernaut] [runner] relay hub cannot listen: {exc}", file=sys.stderr, flush=True)

    async def _close(self) -> None:
        if self._bind_retry is not None:
            self._bind_retry.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await self._bind_retry
            self._bind_retry = None
        self._address = None
        await self._hub.stop()
        self._affinity.close()
        if self._host_autonomous is not None:
            self._hub.unregister_local_node(self._host_autonomous.capabilities_sync().runner_id)
            self._host_autonomous.close()
            self._host_autonomous = None
        if self._fallback_daemon is not None:
            self._fallback_daemon.close()


def open_runner(
    config: HibernautConfig, *, environ: MutableMapping[str, str] | None = None
) -> RunnerHandle | None:
    if not config.runner.enabled:
        return None
    if config.runner.mode == "relay":
        return RelayRunnerHandle(config, os.environ if environ is None else environ)
    return InProcessRunnerHandle(config)


def open_memory_hub(config: MemoryHubConfig, *, ledger: RunLedger | None) -> GovernedMemoryHub:
    return GovernedMemoryHub(config, audit=ledger.memory_audit() if ledger is not None else None)


def open_memory_http(
    config: MemoryHTTPConfig,
    hub: GovernedMemoryHub,
    *,
    environ: MutableMapping[str, str] | None = None,
) -> ScopedMemoryHTTPServer | None:
    if not config.enabled:
        return None
    env = os.environ if environ is None else environ
    missing = [t.token_env for t in config.tokens if not env.get(t.token_env, "").strip()]
    if missing:
        raise ValueError(f"memory_hub.http needs {', '.join(missing)} in the environment")
    # Executor subprocesses inherit os.environ; moving the tokens out keeps them away from agents.
    secrets = {t.subject: env.pop(t.token_env).strip() for t in config.tokens}
    if len(set(secrets.values())) < len(secrets):
        raise ValueError("memory_hub.http: two entries hold the same token")
    auth = StaticTokenAuth({
        secrets[t.subject]: AuthPrincipal(
            subject=t.subject, role=t.role, allowed_projects=t.allowed_projects, allow_kb=t.allow_kb
        )
        for t in config.tokens
    })
    server = ScopedMemoryHTTPServer(hub, auth, host=config.listen_host, port=config.listen_port)
    server.start_background()
    host, port = server.address
    print(f"[hibernaut] [memory_hub] HTTP and MCP service on http://{host}:{port}", file=sys.stderr, flush=True)
    if host not in _LOOPBACK_ADDRESSES:
        print(
            "[hibernaut] [memory_hub] WARNING: the service speaks plain HTTP; put TLS in front of it before other "
            "hosts use it.",
            file=sys.stderr,
            flush=True,
        )
    return server


def open_collaboration(
    config: CollaborationConfig,
    hub: GovernedMemoryHub,
    *,
    environ: MutableMapping[str, str] | None = None,
) -> CollaborationRuntime | None:
    if not config.enabled:
        return None
    env = os.environ if environ is None else environ
    taskboard: TaskboardMCPClient | None = None
    if config.taskboard.mcp_url:
        taskboard = TaskboardMCPClient(config.taskboard.mcp_url, _take_token(env, config.taskboard.token_env, "taskboard"))
    roles = open_role_store(hub)
    return CollaborationRuntime(
        role_store=roles,
        suggestions=SuggestionStore(hub.root / "suggestions.db") if config.hub.enabled else None,
        closeouts=CloseoutStore(hub.root / "closeouts"),
        memory_sink=CloseoutMemorySink(hub, roles, {p.role_id for p in config.experts}),
        pool=ExpertPoolRegistry(config.experts),
        taskboard=taskboard,
    )


def open_collaboration_hub(
    config: CollaborationConfig,
    runtime: CollaborationRuntime,
    coordinator: CloseoutCoordinator,
    *,
    hub: GovernedMemoryHub,
    ledger: RunLedger | None,
    environ: MutableMapping[str, str] | None = None,
) -> CollaborationHubServer | None:
    link = config.hub
    if not link.enabled:
        return None
    env = os.environ if environ is None else environ
    server = CollaborationHubServer(
        host=link.listen_host, port=link.listen_port, base_path=link.base_path,
        bearer_token=_take_token(env, link.token_env, "hub"), reviewer=link.reviewer,
        role_store=runtime.role_store, closeout_store=runtime.closeouts, closeout_coordinator=coordinator,
        expert_pool=runtime.pool, project_reviewer=ProjectProposalReviewer(hub), suggestions=runtime.suggestions,
        state_provider=HubState(hub=hub, ledger=ledger, taskboard=runtime.taskboard),
    )
    server.start_background()
    host, port = server.address
    print(f"[hibernaut] [collaboration] hub on http://{host}:{port}{link.base_path}/", file=sys.stderr, flush=True)
    if host not in _LOOPBACK_ADDRESSES:
        print(
            "[hibernaut] [collaboration] WARNING: the hub speaks plain HTTP; put TLS in front of it before other hosts "
            "use it.",
            file=sys.stderr,
            flush=True,
        )
    return server


def _take_token(env: MutableMapping[str, str], name: str, section: str) -> str:
    # Executor subprocesses inherit os.environ; moving the token out keeps it away from agents.
    token = env.pop(name, "").strip()
    if not token:
        raise ValueError(f"collaboration.{section} needs {name} in the environment")
    return token


def _runner_dir(config: HibernautConfig, configured: str) -> Path:
    if configured:
        return Path(configured)
    return Path(config.runtime.db_path).expanduser().resolve().parent / "runner"


def _runner_projects(config: HibernautConfig) -> dict[str, ProjectCheckout]:
    return {
        project.name: ProjectCheckout(
            project_key=project.name,
            checkout_path=Path(project.checkout).expanduser().resolve(),
            default_base_ref=f"origin/{project.delivery.base_branch}" if project.delivery is not None else "origin/main",
        )
        for project in config.projects.values()
    }


def _address_missing(host: str) -> bool:
    # asyncio reports a bind to an address this host lacks without its errno; a plain socket keeps it.
    try:
        infos = socket.getaddrinfo(host, 0, type=socket.SOCK_STREAM)
    except OSError:
        return False
    for family, kind, proto, _, address in infos:
        with socket.socket(family, kind, proto) as probe:
            try:
                probe.bind(address)
            except OSError as exc:
                if exc.errno == errno.EADDRNOTAVAIL:
                    continue
            return False
    return bool(infos)


_FALLBACK_CEILING = 1024


def _fallback_daemon(config: HibernautConfig) -> RunnerDaemon:
    # The node's shape on this host: read-only, Read / Grep / Glob confined to the Run's
    # detached worktree of the project checkout, each call still put to the worker's PermissionPort.
    link = config.runner
    state_dir = _runner_dir(config, link.state_dir) / "fallback"
    return RunnerDaemon(
        RunnerConfig(
            runner_id=link.runner_id,
            # This host's slots ([runner.local]) admit each fallen-back Run; max_concurrent only caps them further.
            max_concurrent=link.max_concurrent or _FALLBACK_CEILING,
            worktree_backend="git",
            interactive_surface="none",
            namespaces={
                RUNNER_NAMESPACE: NamespacePolicy(
                    namespace=RUNNER_NAMESPACE, prefix=RUNNER_NAMESPACE, allowed_callers=(RUNNER_CALLER_ID,)
                )
            },
            projects=_runner_projects(config),
            state_dir=state_dir,
            logs_dir=Path(link.logs_dir) if link.logs_dir else state_dir / "logs",
            readonly_only=True,
        ),
        drivers=_fallback_drivers(config),
        tool_guard=workspace_read_refusal,
    )


def _fallback_drivers(config: HibernautConfig) -> dict[str, CLIDriver]:
    link = config.runner
    model = link.fallback_model or None
    return {name: agent_driver(name, link.fallback_command, model=model) for name in link.executors}


def _runner_drivers(config: HibernautConfig) -> dict[str, CLIDriver]:
    return {name: runner_driver(config.agents[name], config.executors[name]) for name in config.runner.executors}
