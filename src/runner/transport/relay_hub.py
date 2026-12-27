from __future__ import annotations

import asyncio
import hmac
import ipaddress
import json
import logging
import ssl
from collections import OrderedDict
from contextlib import asynccontextmanager
from dataclasses import dataclass, replace
from typing import Any, cast
from collections.abc import AsyncGenerator, Callable, Collection, Mapping, Sequence

from runner.bundle_retention import RecentBundles
from runner.protocol import (
    InterruptRequest,
    InterruptResult,
    ReclaimRequest,
    ReclaimResult,
    RunIdentity,
    RunRequest,
    RunResult,
    RunnerCapabilities,
    SESSION_RUNNER_KEY,
    ToolAuthorizer,
    ToolCall,
    ToolDecision,
    run_identity,
    utc_now_iso,
)
from runner.registry import (
    NoEligibleRunnerError,
    NodeAffinityOfflineError,
    NodeRegistry,
    RunnerRouter,
    WorkspaceAffinityStore,
)
from runner.transport.relay_client import RelayDaemonPort
from runner.transport.ws_protocol import (
    CLOSE_AUTH_FAILED,
    CLOSE_NORMAL,
    CLOSE_SUPERSEDED,
    MAX_NODE_MESSAGE_BYTES,
    WSConnectionClosed,
    WSProtocolError,
    recv_json,
    send_close,
    send_json,
    server_handshake,
)


_log = logging.getLogger(__name__)


class RunnerConnectionLostError(ConnectionError):
    def __init__(self, runner_id: str, run_id: str, reason: str) -> None:
        super().__init__(f"runner {runner_id!r} {reason}; run {run_id} was not completed")
        self.runner_id = runner_id
        self.run_id = run_id


class RunIdConflictError(ValueError):
    pass


# How many finished runs the hub remembers for run_id retries (the idempotency window). A retry inside it gets the
# recorded result instead of a second execution on whichever node has a free slot now.
FINISHED_RUN_CACHE_SIZE = 4096
# A reclaim that keeps leftovers commits and bundles on the node first; the RPC waits this long for it.
RECLAIM_TIMEOUT_SECONDS = 120.0


@dataclass(slots=True)
class _RunnerConn:
    runner_id: str
    conn_epoch: int
    reader: asyncio.StreamReader
    writer: asyncio.StreamWriter
    send_lock: asyncio.Lock


@dataclass(slots=True)
class _DispatchGate:
    lock: asyncio.Lock
    users: int = 0


@dataclass(frozen=True, slots=True)
class RelayNode:
    # One node's own token, and the addresses it may connect from (empty: any address the hub admits).
    token: str
    peers: frozenset[str] = frozenset()


class RunnerRelayHub:
    def __init__(
        self,
        *,
        shared_token: str = "",
        affinity: WorkspaceAffinityStore,
        registry: NodeRegistry | None = None,
        path: str = "/ws/runner",
        auth_timeout_seconds: float = 5.0,
        heartbeat_seconds: float = 20.0,
        stale_after_seconds: float = 180.0,
        ack_timeout_seconds: float = 10.0,
        admit: Callable[[RunnerCapabilities], str | None] | None = None,
        ssl_context: ssl.SSLContext | None = None,
        allowed_peers: Collection[str] | None = None,
        nodes: Mapping[str, RelayNode] | None = None,
    ) -> None:
        if bool(shared_token) == bool(nodes):
            raise ValueError("give either shared_token or nodes")
        if nodes and (any(not n.token for n in nodes.values()) or len({n.token for n in nodes.values()}) < len(nodes)):
            raise ValueError("every node needs a token of its own")
        # A node's token admits that runner_id only, so one node cannot take over another's connection.
        self._nodes = {
            runner_id: (node.token, frozenset(ipaddress.ip_address(p) for p in node.peers))
            for runner_id, node in (nodes or {}).items()
        }
        # A hub listening beyond loopback: TLS after the peer check, so an address not listed gets no handshake at all.
        self._ssl = ssl_context
        self._allowed_peers = (
            frozenset(ipaddress.ip_address(p) for p in allowed_peers) if allowed_peers is not None else None
        )
        # Says why an authenticated node may not serve here, or None; asked for the hello and every heartbeat report.
        self.notice_sink: Callable[[str, str, dict[str, Any], dict[str, Any]], None] | None = None
        # Told the runner_id of each node that connects (and reconciles its workspaces), so work held back while it was
        # away is sent now.
        self.on_ready_workspaces: Callable[[RunnerCapabilities, Sequence[Mapping[str, str]]], None] | None = None
        self.on_workspace_write: Callable[[RunRequest, str], None] | None = None
        self.on_run_finished: Callable[[], None] | None = None
        self.on_node_online: Callable[[str], None] | None = None
        # About the host, sent to each node in its welcome (e.g. the code the host runs, for nodes that follow it).
        self.host_labels: dict[str, str] = {}
        self._admit = admit
        self._token = shared_token
        self._affinity = affinity
        self._registry = registry or NodeRegistry()
        for caps in affinity.known_nodes():
            # A node taken off [runner.nodes] could not connect again: it is no one to wait for.
            if not self._nodes or caps.runner_id in self._nodes:
                self._registry.remember(caps)
        self._router = RunnerRouter(self._registry, self._affinity)
        self._path = path
        self._auth_timeout = auth_timeout_seconds
        self._heartbeat_seconds = heartbeat_seconds
        # How long a node may go without answering before its connection and Runs are dropped. A node behind a NetBird
        # relay loses its tunnel for 40-90 s while the tunnel is rebuilt (MBP, 12-05: 56 rebuilds in two days); TCP
        # carries on once it is back, so a shorter wait turns each rebuild into lost Runs. Never under two heartbeats.
        self._stale_after = max(stale_after_seconds, 2 * heartbeat_seconds)
        self._ack_timeout = ack_timeout_seconds

        self._server: asyncio.AbstractServer | None = None
        self._conns: dict[str, _RunnerConn] = {}
        self._local_daemons: dict[str, tuple[int, RelayDaemonPort]] = {}
        self._run_to_runner: dict[str, str] = {}
        # Runs a node has accepted, by run_id: runner_of() names a node only once it took the Run, not one tried first.
        self._accepted: dict[str, str] = {}
        # Connection epoch each in-flight run was submitted on; a run belongs to that connection only.
        self._run_epoch: dict[str, int] = {}
        self._pending_ack: dict[str, asyncio.Future[dict[str, Any]]] = {}
        self._pending_result: dict[str, asyncio.Future[RunResult]] = {}
        self._pending_rpc: dict[str, asyncio.Future[dict[str, Any]]] = {}
        self._inflight: dict[str, asyncio.Future[RunResult]] = {}
        self._inflight_identity: dict[str, RunIdentity] = {}
        self._authorizers: dict[str, ToolAuthorizer] = {}
        self._authorize_tasks: set[asyncio.Task[None]] = set()
        self._finished: OrderedDict[str, tuple[RunIdentity, RunResult]] = OrderedDict()
        self._bundled = RecentBundles()
        # Each pending rpc belongs to the connection it was sent on (runner_id, conn_epoch).
        self._rpc_target: dict[str, tuple[str, int]] = {}
        self._dispatch_gates: dict[tuple[str, str, str, str], _DispatchGate] = {}
        self._hb_task: asyncio.Task[None] | None = None
        self._rpc_seq = 0
        self._stopping = False

    @property
    def registry(self) -> NodeRegistry:
        return self._registry

    @property
    def affinity(self) -> WorkspaceAffinityStore:
        return self._affinity

    def register_local_node(self, daemon: RelayDaemonPort) -> None:
        # Registers an in-process peer node (e.g., this host under N3-A three-machine equalization)
        # into the same NodeRegistry, WorkspaceAffinityStore, and RunnerRouter as remote WS nodes.
        caps = daemon.capabilities_sync()
        if caps.runner_id in self._conns:
            raise ValueError(f"runner {caps.runner_id!r} already connected over relay")
        epoch = self._registry.next_epoch(caps.runner_id)
        self._local_daemons[caps.runner_id] = (epoch, daemon)
        self._registry.register(caps.runner_id, epoch, caps)
        self._affinity.remember_node(caps)
        self._reconcile(caps, daemon.worktrees.list_ready_work_keys())
        if self.on_node_online is not None:
            self.on_node_online(caps.runner_id)

    def _reconcile(self, caps: RunnerCapabilities, ready: Sequence[Mapping[str, str]]) -> None:
        self._affinity.reconcile_runner(caps.runner_id, ready)
        if self.on_ready_workspaces is not None:
            self.on_ready_workspaces(caps, ready)

    def refresh_local_node(self, runner_id: str) -> None:
        epoch, daemon = self._local_daemons[runner_id]
        self._registry.calibrate_heartbeat(runner_id, epoch, daemon.capabilities_sync(), reconcile_slots=False)

    def unregister_local_node(self, runner_id: str) -> None:
        entry = self._local_daemons.pop(runner_id, None)
        if entry is not None:
            self._registry.mark_offline(runner_id, entry[0])

    async def start(self, host: str = "127.0.0.1", port: int = 0) -> tuple[str, int]:
        self._server = await asyncio.start_server(self._handle_client, host=host, port=port)
        self._hb_task = asyncio.create_task(self._heartbeat_loop())
        sock = self._server.sockets[0]
        addr = sock.getsockname()
        return str(addr[0]), int(addr[1])

    async def stop(self) -> None:
        if self._hb_task is not None:
            self._hb_task.cancel()
            try:
                await self._hb_task
            except asyncio.CancelledError:
                pass
        # No new connection from here on, one still in its handshake included: wait_closed() waits for every handler.
        self._stopping = True
        if self._server is not None:
            self._server.close()
        for task in list(self._authorize_tasks):
            task.cancel()
        for conn in list(self._conns.values()):
            await send_close(conn.writer, CLOSE_NORMAL, "hub shutdown", mask=False)
        self._conns.clear()
        for rid in list(self._local_daemons):
            self.unregister_local_node(rid)
        if self._server is not None:
            await self._server.wait_closed()

    async def capabilities(self) -> RunnerCapabilities:
        online = self._registry.list_online()
        if not online:
            raise NoEligibleRunnerError("no online runners connected")
        return online[0].capabilities

    def runner_of(self, run_id: str) -> str | None:
        # The node that accepted a Run in flight; None before it did (another node may still take it after a refusal).
        return self._accepted.get(run_id)

    async def wait_online(self, runner_id: str, timeout: float) -> bool:
        # True once the node is connected; False after timeout.
        deadline = asyncio.get_running_loop().time() + timeout
        while runner_id not in self._conns and runner_id not in self._local_daemons:
            if asyncio.get_running_loop().time() >= deadline:
                return False
            await asyncio.sleep(0.05)
        return True

    def keeps_runs(self, runner_id: str) -> bool:
        # A node in this process stops with it; a remote one says whether its Runs outlive the connection.
        if runner_id in self._local_daemons:
            return False
        rec = self._registry.get(runner_id)
        return rec is not None and rec.capabilities.keeps_runs

    async def run(
        self, req: RunRequest, *, caller_id: str = "hibernaut", authorizer: ToolAuthorizer | None = None,
        rejoin: str | None = None,
    ) -> RunResult:
        # run_id is the idempotency key across waiters and retries of one request: every caller of the same run_id
        # shares one submission and one reserved slot, a caller that times out or is cancelled leaves the submission
        # running for the rest, and a finished run is answered from its recorded result. A run_id reused for another
        # request (caller, workspace or executor) is refused, the same rule the daemon applies.
        # rejoin names the node a Run was sent to before this process started (keeps_runs): the request goes there
        # alone, without a slot, and the node joins the Run or answers with its result.
        if authorizer is not None:
            req = replace(req, authorize_tools=True)
        elif req.authorize_tools:
            raise PermissionError(f"run {req.run_id} requires tool authorization, but no authorizer is attached")
        identity = run_identity(req, caller_id)
        finished = self._finished.get(req.run_id)
        if finished is not None:
            if finished[0] != identity:
                raise RunIdConflictError(f"run_id {req.run_id!r} belongs to another request")
            return finished[1]
        task = self._inflight.get(req.run_id)
        if task is not None:
            if self._inflight_identity.get(req.run_id) != identity:
                raise RunIdConflictError(f"run_id {req.run_id!r} belongs to another request")
        else:
            task = asyncio.ensure_future(self._submit_and_wait(req, caller_id, rejoin))
            self._inflight[req.run_id] = task
            self._inflight_identity[req.run_id] = identity
            if authorizer is not None:
                self._authorizers[req.run_id] = authorizer
            task.add_done_callback(lambda t, rid=req.run_id, ident=identity: self._on_submission_done(rid, ident, t))
        return await asyncio.shield(task)

    def _on_submission_done(self, run_id: str, identity: RunIdentity, task: asyncio.Future[RunResult]) -> None:
        if self._inflight.get(run_id) is task:
            del self._inflight[run_id]
            self._inflight_identity.pop(run_id, None)
            self._authorizers.pop(run_id, None)
        if task.cancelled():
            return
        if task.exception() is not None:  # retrieved here so a submission nobody waits for any more does not warn
            return
        result = task.result()
        # A refusal ran nothing, so a retry may still run it; anything else ran (or was stopped) on its node.
        if result.status != "refused":
            self._finished[run_id] = (identity, result)
            self._finished.move_to_end(run_id)
            while len(self._finished) > FINISHED_RUN_CACHE_SIZE:
                self._finished.popitem(last=False)
            for old in self._bundled.admit(run_id, result):
                if (cached := self._finished.get(old)) is not None:
                    self._finished[old] = (cached[0], replace(cached[1], bundle=None))

    async def _submit_and_wait(self, req: RunRequest, caller_id: str, rejoin: str | None = None) -> RunResult:
        async with self.dispatch_gate(req):
            runner_id, res_fut = await self._dispatch(req, caller_id, rejoin)
        self._accepted[req.run_id] = runner_id
        try:
            return await res_fut
        finally:
            self._forget_run(req.run_id)
            self._accepted.pop(req.run_id, None)
            if rejoin is None:
                # A rejoined Run took no slot here: the node counted it in its hello, and the next heartbeat corrects it.
                self._registry.release_slot(runner_id)
            if runner_id in self._local_daemons:
                self.refresh_local_node(runner_id)
            if self.on_run_finished is not None and not req.remote_readonly_ok:
                self.on_run_finished()

    @asynccontextmanager
    async def dispatch_gate(self, req: RunRequest | ReclaimRequest) -> AsyncGenerator[None, None]:
        # Writes to one workspace are dispatched one at a time, up to the node's acknowledgement: while a claim is
        # unconfirmed nobody else may lean on it, so a rejection proves that no request on that node uses the
        # workspace and the claim can be released.
        if isinstance(req, RunRequest) and req.readonly:
            yield
            return
        key = (req.namespace, req.project_key, req.owner_scope, req.work_key)
        gate = self._dispatch_gates.get(key)
        if gate is None:
            gate = self._dispatch_gates[key] = _DispatchGate(lock=asyncio.Lock())
        gate.users += 1
        try:
            async with gate.lock:
                yield
        finally:
            self._drop_gate_user(key, gate)

    def _drop_gate_user(self, key: tuple[str, str, str, str], gate: _DispatchGate) -> None:
        gate.users -= 1
        if gate.users == 0 and self._dispatch_gates.get(key) is gate:
            del self._dispatch_gates[key]

    async def _dispatch(
        self, req: RunRequest, caller_id: str, rejoin: str | None = None
    ) -> tuple[str, asyncio.Future[RunResult]]:
        excluded: set[str] = set()
        loop = asyncio.get_running_loop()
        while True:
            if rejoin is not None:
                # The node already counts the Run in its slots (the hello reserved them), so none is taken here.
                runner_id = rejoin
                if runner_id not in self._conns:
                    raise NodeAffinityOfflineError(runner_id, req.work_key)
            else:
                runner_id = self._router.select_node(req, exclude=excluded)
                if not self._registry.reserve_slot(runner_id):
                    excluded.add(runner_id)
                    continue
            local_entry = self._local_daemons.get(runner_id)
            if local_entry is not None:
                epoch, daemon = local_entry
                if not req.readonly:
                    self._claim_workspace(req, runner_id)
                self._run_to_runner[req.run_id] = runner_id
                self._run_epoch[req.run_id] = epoch

                async def _run_local(d: RelayDaemonPort = daemon, rid: str = runner_id) -> RunResult:
                    result = await d.run(
                        _for_node(req, rid), caller_id=caller_id, authorizer=self._authorizers.get(req.run_id)
                    )
                    return _attributed(result, rid)

                res_fut = asyncio.ensure_future(_run_local())
                return runner_id, res_fut

            conn = self._conns.get(runner_id)
            if conn is None:
                self._registry.release_slot(runner_id)
                excluded.add(runner_id)
                continue

            # Claimed in the same loop step that selected the node, before the first await: a concurrent submit for
            # this workspace sees the binding and goes to the same node instead of building a second copy.
            claimed = not req.readonly and rejoin is None and self._claim_workspace(req, runner_id)

            ack_fut: asyncio.Future[dict[str, Any]] = loop.create_future()
            res_fut: asyncio.Future[RunResult] = loop.create_future()
            self._pending_ack[req.run_id] = ack_fut
            self._pending_result[req.run_id] = res_fut
            self._run_to_runner[req.run_id] = runner_id
            self._run_epoch[req.run_id] = conn.conn_epoch

            try:
                self._affinity.record_notice_route(req, runner_id)
                await self._send(
                    conn,
                    {
                        "type": "run.submit",
                        "conn_epoch": conn.conn_epoch,
                        "caller_id": caller_id,
                        "request": _for_node(req, runner_id).to_dict(),
                        "ts": utc_now_iso(),
                    },
                )
                # No ack deadline: once sent, the runner may already be executing, so giving up here would leave a
                # run nobody waits for. A lost connection fails this future (_fail_runs_of).
                ack = await ack_fut
            except BaseException as exc:
                self._pending_ack.pop(req.run_id, None)
                self._forget_run(req.run_id)
                self._registry.release_slot(runner_id)
                if res_fut.done():
                    res_fut.exception()  # a lost connection failed it together with ack_fut; nobody else awaits it
                if isinstance(exc, OSError) and not isinstance(exc, RunnerConnectionLostError):
                    raise RunnerConnectionLostError(runner_id, req.run_id, str(exc)) from exc
                raise

            if not ack.get("accepted"):
                self._forget_run(req.run_id)
                self._registry.release_slot(runner_id)
                if claimed:
                    # The node said no, so it never ran this: the workspace is free for any node again. Without such
                    # an answer (a lost connection) the claim stays until the node's hello reconciles it.
                    self._affinity.unbind(
                        namespace=req.namespace,
                        project_key=req.project_key,
                        owner_scope=req.owner_scope,
                        work_key=req.work_key,
                    )
                if ack.get("reason") == "slots_full":
                    if rejoin is not None:
                        # It does not know the Run (it never started it) and has no slot for it now.
                        raise NodeAffinityOfflineError(runner_id, req.work_key, online=True, busy=True)
                    excluded.add(runner_id)
                    continue
                raise RuntimeError(f"runner {runner_id!r} rejected run: {ack.get('reason')}")

            if not req.readonly:
                self._affinity.bind(
                    namespace=req.namespace,
                    project_key=req.project_key,
                    owner_scope=req.owner_scope,
                    work_key=req.work_key,
                    runner_id=runner_id,
                )

            return runner_id, res_fut

    def _claim_workspace(self, req: RunRequest, runner_id: str) -> bool:
        if self.on_workspace_write is not None:
            try:
                self.on_workspace_write(req, runner_id)
            except Exception:
                self._registry.release_slot(runner_id)
                raise
        if self._affinity.lookup(
            namespace=req.namespace,
            project_key=req.project_key,
            owner_scope=req.owner_scope,
            work_key=req.work_key,
        ) is not None:
            return False
        self._affinity.bind(
            namespace=req.namespace,
            project_key=req.project_key,
            owner_scope=req.owner_scope,
            work_key=req.work_key,
            runner_id=runner_id,
        )
        return True

    def _drop_connection(self, conn: _RunnerConn, reason: str) -> None:
        self._fail_runs_of(conn, reason)
        if self._conns.get(conn.runner_id) is conn:
            self._conns.pop(conn.runner_id, None)
            self._registry.mark_offline(conn.runner_id, conn.conn_epoch)
        try:
            conn.writer.close()
        except OSError:
            pass

    def _forget_run(self, run_id: str) -> None:
        self._pending_result.pop(run_id, None)
        self._run_to_runner.pop(run_id, None)
        self._run_epoch.pop(run_id, None)

    def _fail_runs_of(self, conn: _RunnerConn, reason: str) -> None:
        # The runner side cancels (and reaps) runs whose connection is gone, and a new connection does not adopt
        # them, so their callers get a terminal error and may retry under a new run_id.
        for rid, rnode in list(self._run_to_runner.items()):
            if rnode != conn.runner_id or self._run_epoch.get(rid) != conn.conn_epoch:
                continue
            err = RunnerConnectionLostError(conn.runner_id, rid, reason)
            for pending in (self._pending_ack.pop(rid, None), self._pending_result.get(rid)):
                if pending is not None and not pending.done():
                    pending.set_exception(err)

    async def recover_run(self, runner_id: str, run_id: str) -> RunResult | None:
        if runner_id not in self._local_daemons and runner_id not in self._conns:
            raise RunnerConnectionLostError(runner_id, run_id, "is offline")
        try:
            result = await self.query_run(runner_id, run_id)
            return result if result is not None and result.run_id == run_id else None
        except (OSError, EOFError, WSConnectionClosed) as exc:
            raise RunnerConnectionLostError(runner_id, run_id, str(exc)) from exc

    async def query_run(self, runner_id: str, run_id: str, *, caller_id: str = "hibernaut") -> RunResult | None:
        local_entry = self._local_daemons.get(runner_id)
        if local_entry is not None:
            qres = local_entry[1].query_run(run_id, caller_id=caller_id)
            return _attributed(qres, runner_id) if qres is not None else None
        conn = self._conns.get(runner_id)
        if conn is None:
            return None
        resp = await self._rpc(conn, "run.query", {"caller_id": caller_id, "run_id": run_id})
        res_raw = resp.get("result")
        return _attributed(RunResult.from_dict(cast(Mapping[str, Any], res_raw)), runner_id) if isinstance(
            res_raw, Mapping) else None

    async def interrupt(self, req: InterruptRequest, *, caller_id: str = "hibernaut") -> InterruptResult:
        # Only the caller that submitted a run may stop it; the node checks the same against its own record.
        identity = self._inflight_identity.get(req.run_id)
        runner_id = self._run_to_runner.get(req.run_id)
        if runner_id is None or identity is None or identity[0] != caller_id:
            return InterruptResult(run_id=req.run_id, accepted=False, state="not_found")
        local_entry = self._local_daemons.get(runner_id)
        if local_entry is not None:
            return await local_entry[1].interrupt(req, caller_id=caller_id)
        conn = self._conns.get(runner_id)
        if conn is None:
            return InterruptResult(run_id=req.run_id, accepted=False, state="not_found")
        resp = await self._rpc(conn, "run.interrupt", {"caller_id": caller_id, "request": req.to_dict()})
        return InterruptResult.from_dict(cast(Mapping[str, Any], resp["result"]))

    async def reclaim_workspace(self, req: ReclaimRequest, *, caller_id: str = "hibernaut") -> ReclaimResult:
        runner_id = self._affinity.lookup(
            namespace=req.namespace,
            project_key=req.project_key,
            owner_scope=req.owner_scope,
            work_key=req.work_key,
        )
        if runner_id is None:
            return ReclaimResult(
                reclaimed=False,
                status="not_found",
                reason="no affinity binding found for work_key",
                blockers=(),
            )
        return await self._reclaim_on_node(req, runner_id, caller_id=caller_id)

    async def reclaim_pending(self, req: ReclaimRequest, runner_id: str, *, still_pending: Callable[[], bool]) -> ReclaimResult:
        # A new dispatch can reopen a row while a sweep is working through its list. Recheck under its dispatch lock.
        async with self.dispatch_gate(req):
            if not still_pending():
                return ReclaimResult(reclaimed=False, status="blocked", reason="task reopened or reclaim superseded")
            if not runner_id:
                # Older ledger rows may predate the acknowledgement identifying their node.
                return await self.reclaim_workspace(req)
            return await self._reclaim_on_node(req, runner_id, caller_id="hibernaut")

    async def _reclaim_on_node(self, req: ReclaimRequest, runner_id: str, *, caller_id: str) -> ReclaimResult:
        # A retry after a lost result can still ask the original owner after its hello dropped the binding.
        local_entry = self._local_daemons.get(runner_id)
        if local_entry is not None:
            result = await local_entry[1].reclaim_workspace(req, caller_id=caller_id)
        else:
            conn = self._conns.get(runner_id)
            if conn is None:
                return ReclaimResult(
                    reclaimed=False,
                    status="blocked",
                    reason=f"affinity runner {runner_id!r} is offline",
                    blockers=("runner_offline",),
                    runner_id=runner_id,
                )
            resp = await self._rpc(
                conn,
                "reclaim.request",
                {"caller_id": caller_id, "request": req.to_dict()},
                # Saving leftovers commits and bundles on the node before the directory goes.
                timeout=max(self._ack_timeout, RECLAIM_TIMEOUT_SECONDS),
            )
            result = ReclaimResult.from_dict(cast(Mapping[str, Any], resp["result"]))
        result = replace(result, runner_id=runner_id)
        if result.reclaimed or result.status == "not_found":
            self._affinity.unbind(
                namespace=req.namespace,
                project_key=req.project_key,
                owner_scope=req.owner_scope,
                work_key=req.work_key, runner_id=runner_id,
            )
        return result

    async def _rpc(
        self, conn: _RunnerConn, frame_type: str, body: dict[str, Any], *, timeout: float | None = None,
    ) -> dict[str, Any]:
        self._rpc_seq += 1
        rpc_id = f"rpc_{self._rpc_seq}"
        fut: asyncio.Future[dict[str, Any]] = asyncio.get_running_loop().create_future()
        self._pending_rpc[rpc_id] = fut
        self._rpc_target[rpc_id] = (conn.runner_id, conn.conn_epoch)
        try:
            payload = dict(body)
            payload["type"] = frame_type
            payload["rpc_id"] = rpc_id
            payload["conn_epoch"] = conn.conn_epoch
            payload["ts"] = utc_now_iso()
            await self._send(conn, payload)
            return await asyncio.wait_for(fut, timeout=self._ack_timeout if timeout is None else timeout)
        finally:
            self._pending_rpc.pop(rpc_id, None)
            self._rpc_target.pop(rpc_id, None)

    async def _send(self, conn: _RunnerConn, payload: Mapping[str, Any]) -> None:
        async with conn.send_lock:
            await send_json(conn.writer, payload, mask=False)

    async def _handle_client(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        conn: _RunnerConn | None = None
        try:
            peer = _peer_address(writer)
            if self._allowed_peers is not None:
                if peer is None or peer not in self._allowed_peers:
                    _log.warning("relay refused a connection from %s: not an allowed peer", peer)
                    return
            if self._ssl is not None:
                await writer.start_tls(self._ssl, ssl_handshake_timeout=self._auth_timeout)

            def _loopback_http(req_path: str) -> str | None:
                if req_path != "/status" or peer is None or not peer.is_loopback:
                    return None
                nodes = [
                    {
                        "id": rec.runner_id,
                        "name": rec.runner_id,
                        "online": rec.online,
                        "used": max(rec.capabilities.slots.active_runs, rec.reserved_slots),
                        "capacity": rec.capabilities.slots.max_concurrent,
                    }
                    for rec in self._registry.list_all()
                ]
                return json.dumps({"nodes": nodes})

            upgraded = await asyncio.wait_for(
                server_handshake(reader, writer, expected_path=self._path, http_handler=_loopback_http),
                timeout=self._auth_timeout,
            )
            if upgraded is False:
                return
            hello = await asyncio.wait_for(
                recv_json(reader, writer, expect_masked=True, send_masked=False),
                timeout=self._auth_timeout,
            )
            if hello.get("type") != "hello":
                await send_close(writer, CLOSE_AUTH_FAILED, "expected hello", mask=False)
                return
            token = str(hello.get("token", ""))
            caps = RunnerCapabilities.from_dict(cast(Mapping[str, Any], hello["capabilities"]))
            runner_id = caps.runner_id
            failure = self._authenticate(token, runner_id, peer)
            if failure is not None:
                _log.warning("relay refused a connection: %s", failure)
                await send_close(writer, CLOSE_AUTH_FAILED, "invalid token", mask=False)
                return
            if self._stopping:
                await send_close(writer, CLOSE_NORMAL, "hub shutdown", mask=False)
                return
            refusal = self._admit(caps) if self._admit is not None else None
            if refusal is not None:
                _log.warning("relay refused runner %r: %s", runner_id, refusal)
                await send_close(writer, CLOSE_AUTH_FAILED, refusal, mask=False)
                return
            if runner_id in self._local_daemons:
                await send_close(writer, CLOSE_AUTH_FAILED, "runner_id belongs to local node", mask=False)
                return
            epoch = self._registry.next_epoch(runner_id)

            old = self._conns.get(runner_id)
            if old is not None:
                self._fail_runs_of(old, "connection superseded")
                await send_close(old.writer, CLOSE_SUPERSEDED, "superseded by new connection", mask=False)

            conn = _RunnerConn(
                runner_id=runner_id,
                conn_epoch=epoch,
                reader=reader,
                writer=writer,
                send_lock=asyncio.Lock(),
            )
            self._conns[runner_id] = conn
            self._registry.register(runner_id, epoch, caps)
            self._affinity.remember_node(caps)
            ready_keys = hello.get("ready_work_keys")
            if isinstance(ready_keys, list):
                self._reconcile(caps, cast(list[Mapping[str, str]], ready_keys))

            await self._send(
                conn,
                {
                    "type": "welcome",
                    "runner_id": runner_id,
                    "conn_epoch": epoch,
                    "heartbeat_sec": self._heartbeat_seconds,
                    "stale_after_sec": self._stale_after,
                    "host_labels": dict(self.host_labels),
                    "ts": utc_now_iso(),
                },
            )
            if self.on_node_online is not None:
                try:
                    self.on_node_online(runner_id)
                except Exception:  # noqa: BLE001 -- a listener's failure must not drop the node
                    _log.exception("on_node_online failed for %s", runner_id)

            while True:
                frame = await recv_json(reader, writer, expect_masked=True, send_masked=False,
                                        max_bytes=MAX_NODE_MESSAGE_BYTES)
                if frame.get("conn_epoch") != epoch:
                    continue
                if frame.get("type") == "run.notice" and self._conns.get(runner_id) is conn:
                    await self._receive_notice(conn, frame)
                else:
                    self._dispatch_inbound(runner_id, epoch, frame)
        except (
            WSConnectionClosed, WSProtocolError, TimeoutError, KeyError, ValueError, OSError,
            # A peer that hangs up mid-frame or sends an endless header.
            EOFError, asyncio.LimitOverrunError,
        ):
            pass
        finally:
            if conn is not None:
                self._drop_connection(conn, "disconnected")
            else:
                try:
                    writer.close()
                except OSError:
                    pass

    async def _receive_notice(self, conn: _RunnerConn, frame: dict[str, Any]) -> None:
        run_id, notice_id = str(frame.get("run_id", "")), str(frame.get("notice_id", ""))
        route = self._affinity.notice_route(conn.runner_id, run_id)
        if self.notice_sink is None or route is None or not notice_id:
            return
        owner, context = route
        # The hub's original submission fixes the destination, even after reconnect or reclaim.
        self.notice_sink(f"{run_id}/{notice_id}", owner, context, frame)
        await self._send(conn, {"type": "notice.ack", "conn_epoch": conn.conn_epoch, "notice_id": notice_id})

    def _authenticate(
        self, token: str, runner_id: str, peer: ipaddress.IPv4Address | ipaddress.IPv6Address | None,
    ) -> str | None:
        # As bytes: compare_digest raises on a str that is not ASCII.
        given = token.encode("utf-8", "surrogatepass")
        if not self._nodes:
            return None if hmac.compare_digest(given, self._token.encode("utf-8")) else "invalid token"
        known = self._nodes.get(runner_id)
        if known is None or not hmac.compare_digest(given, known[0].encode("utf-8")):
            return f"invalid token for runner {runner_id!r}"
        if known[1] and peer not in known[1]:
            return f"runner {runner_id!r} may not connect from {peer}"
        return None

    def _dispatch_inbound(self, runner_id: str, epoch: int, frame: dict[str, Any]) -> None:
        ftype = frame.get("type")
        if ftype == "pong":
            caps_raw = frame.get("capabilities")
            if isinstance(caps_raw, Mapping):
                caps = RunnerCapabilities.from_dict(cast(Mapping[str, Any], caps_raw))
                refusal = self._admit(caps) if self._admit is not None else None
                if caps.runner_id != runner_id or refusal is not None:
                    # Ends the connection, like any other frame that breaks the protocol.
                    raise ValueError(refusal or "heartbeat reports another runner_id")
                self._registry.calibrate_heartbeat(runner_id, epoch, caps)
        # Replies only count on the connection the request went out on: another node, or an older connection of the
        # same node, may answer late with a matching id, and must neither acknowledge, finish nor answer it.
        elif ftype == "run.accepted":
            rid = str(frame.get("run_id", ""))
            if not self._sent_on(rid, runner_id, epoch):
                return
            fut = self._pending_ack.pop(rid, None)
            if fut is not None and not fut.done():
                fut.set_result(frame)
        elif ftype == "run.completed":
            res = RunResult.from_dict(cast(Mapping[str, Any], frame["result"]))
            if not self._sent_on(res.run_id, runner_id, epoch):
                return
            res = _attributed(res, runner_id)
            fut = self._pending_result.get(res.run_id)
            if fut is not None and not fut.done():
                fut.set_result(res)
        elif ftype == "tool.authorize":
            call = ToolCall.from_dict(cast(Mapping[str, Any], frame["call"]))
            conn = self._conns.get(runner_id)
            if conn is None or conn.conn_epoch != epoch or not self._sent_on(call.run_id, runner_id, epoch):
                return
            task = asyncio.create_task(self._answer_tool_call(conn, call))
            self._authorize_tasks.add(task)
            task.add_done_callback(self._authorize_tasks.discard)
        elif ftype == "rpc.reply":
            rpc_id = str(frame.get("rpc_id", ""))
            if self._rpc_target.get(rpc_id) != (runner_id, epoch):
                return
            fut = self._pending_rpc.get(rpc_id)
            if fut is not None and not fut.done():
                fut.set_result(frame)

    async def _answer_tool_call(self, conn: _RunnerConn, call: ToolCall) -> None:
        authorizer = self._authorizers.get(call.run_id)
        if authorizer is None:
            decision = ToolDecision(action="block", reason="no tool authorizer is attached to this run")
        else:
            try:
                decision = await authorizer(call)
            except Exception as exc:  # noqa: BLE001
                decision = ToolDecision(action="block", reason=f"tool authorization failed: {exc}")
        try:
            await self._send(
                conn,
                {
                    "type": "tool.decision",
                    "conn_epoch": conn.conn_epoch,
                    "run_id": call.run_id,
                    "call_id": call.call_id,
                    "decision": decision.to_dict(),
                    "ts": utc_now_iso(),
                },
            )
        except OSError:
            pass

    def _sent_on(self, run_id: str, runner_id: str, epoch: int) -> bool:
        return self._run_to_runner.get(run_id) == runner_id and self._run_epoch.get(run_id) == epoch

    async def _heartbeat_loop(self) -> None:
        while True:
            await asyncio.sleep(self._heartbeat_seconds)
            for rid, (ep, daemon) in list(self._local_daemons.items()):
                self._registry.calibrate_heartbeat(rid, ep, daemon.capabilities_sync())
            for runner_id in self._registry.sweep_stale(stale_after_seconds=self._stale_after):
                # A node that stopped answering but keeps its socket open would otherwise hold its runs' waiters
                # forever; closing it ends them the same way a disconnect does.
                stale = self._conns.get(runner_id)
                if stale is not None:
                    self._drop_connection(stale, "stopped answering heartbeats")
            for conn in list(self._conns.values()):
                try:
                    await self._send(
                        conn,
                        {"type": "ping", "conn_epoch": conn.conn_epoch, "ts": utc_now_iso()},
                    )
                except OSError:
                    pass


def _peer_address(writer: asyncio.StreamWriter) -> ipaddress.IPv4Address | ipaddress.IPv6Address | None:
    peer: object = writer.get_extra_info("peername")
    if not isinstance(peer, tuple) or not peer:
        return None
    try:
        address = ipaddress.ip_address(str(cast(tuple[object, ...], peer)[0]))
    except ValueError:
        return None
    # A dual-stack socket reports an IPv4 peer as ::ffff:a.b.c.d.
    if isinstance(address, ipaddress.IPv6Address) and address.ipv4_mapped is not None:
        return address.ipv4_mapped
    return address



def _for_node(req: RunRequest, runner_id: str) -> RunRequest:
    owner = req.metadata.get(SESSION_RUNNER_KEY)
    if req.executor_session_id is not None and isinstance(owner, str) and owner != runner_id:
        return replace(req, executor_session_id=None)
    return req


def _attributed(res: RunResult, runner_id: str) -> RunResult:
    # The connection's authenticated runner_id decides who ran it; a node naming another one is not believed.
    if res.runner_id == runner_id and (res.log_ref is None or res.log_ref.runner_id == runner_id):
        return res
    claimed = res.log_ref.runner_id if res.runner_id == runner_id and res.log_ref is not None else res.runner_id
    _log.warning("runner %r reported run %s as %r; result discarded", runner_id, res.run_id, claimed)
    return replace(
        res, runner_id=runner_id, status="failed", error_kind="permission_denied", exit_code=None,
        error_summary=f"runner {runner_id!r} reported this run as {claimed!r}; result discarded",
        stdout_excerpt="", final_text=None, structured_output=None, log_ref=None, executor_session_id=None,
    )
