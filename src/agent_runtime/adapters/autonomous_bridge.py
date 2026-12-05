from __future__ import annotations

import asyncio
from collections.abc import Callable, Mapping, Sequence
from dataclasses import replace
from typing import Any, Literal, Protocol, cast, runtime_checkable

from agent_runtime.adapters.autonomous_protocol import (
    AUTONOMOUS_ENVELOPE_KEY,
    AUTONOMOUS_OUTCOME_KEY,
    AutonomousCheckpoint,
    Handover,
    deserialize_outcome,
    pack_envelope,
)
from agent_runtime.adapters.delivery import DeliveryConfig
from agent_runtime.adapters.executor_cli.process import is_approval, target_events, task_reply_route, task_work_key
from agent_runtime.adapters.executor_cli.run_state import read_state, write_state
from agent_runtime.adapters.runner_bridge import (
    Grant,
    ToolPolicy,
    call_key,
    follow_run,
    run_telemetry,
    submit_waiting,
)
from agent_runtime.core.models import (
    HANDOVER_SOURCE,
    MCP_APPROVAL_SOURCE,
    NODE_RECEIPT_REQUEST,
    PR_WAKE_SOURCE,
    Emit,
    Event,
    RunCancelled,
    RunOutcome,
    RunTelemetry,
    SessionRef,
    Silent,
    Suspend,
    is_session_close,
    is_timed_resume,
    new_id,
)
from agent_runtime.core.ports import ExecutorPort, RunCapabilities, RunContext, SessionStorePort
from runner.protocol import (
    PINNED_RUNNER_KEY,
    ReclaimRequest,
    RunRequest,
    RunResult,
    RunnerPort,
)
from runner.registry import AffinityBusyError, NoEligibleRunnerError, NodeAffinityOfflineError
from runner.transport.relay_hub import RunnerConnectionLostError, RunnerRelayHub

_DEFAULT_NAMESPACE = "hb"
_DEFAULT_NODE_WAIT_RETRY_SECONDS = 300
# state.json in the run directory of a Run sent to a node that keeps Runs: its request and that node.
_STATE_FORMAT = 1
# How long a restarted control host waits for the node of a detached Run to reconnect before it waits by timer.
_REJOIN_WAIT_SECONDS = 60.0
# Runs of one batch that may end at the time limit in a row: each next one goes on from the worktree the last left.
TIMEOUT_LIMIT = 3


def _sent_run(data: Mapping[str, Any] | None) -> tuple[RunRequest, str] | None:
    if data is None:
        return None
    raw, runner_id = data.get("request"), data.get("runner_id")
    if not isinstance(raw, Mapping) or not isinstance(runner_id, str) or not runner_id:
        return None
    try:
        return RunRequest.from_dict(cast(Mapping[str, Any], raw)), runner_id
    except (KeyError, TypeError, ValueError):
        return None


def _strip_runner_suffix(session_id: str | None) -> tuple[str | None, str | None]:
    if not session_id:
        return None, None
    if "@" in session_id:
        inner, runner_id = session_id.rsplit("@", 1)
        if inner and runner_id:
            return inner, runner_id
    return session_id, None


def _tag_runner_suffix(session_id: str | None, runner_id: str) -> str | None:
    if not session_id:
        return None
    return f"{session_id}@{runner_id}"


def receipt_hold(event: Event, sessions: SessionStorePort) -> str | None:
    # Only the retry wake reconciles a lost receipt. Preserve newer messages in the Inbox for the next turn.
    if is_session_close(event) or is_timed_resume(event):
        return None
    session = sessions.get(event.session_id) if event.session_id else (
        sessions.find_by_correlation_key(event.inbox_id, event.correlation_key) if event.correlation_key else None
    )
    if session and session.status == "suspended" and (session.pending_request_id or "").startswith(NODE_RECEIPT_REQUEST + "_"):
        return "waiting for the original node's execution receipt"
    return None


def _answers(events: Sequence[Event], request_id: str | None) -> list[Event]:
    return [event for event in events if request_id and event.payload.get("approval_request_id") == request_id
            and (event.payload.get("event_type") == "approval.decided" or event.source == MCP_APPROVAL_SOURCE)]


@runtime_checkable
class PreviousOwner(Protocol):
    def owns_checkpoint(self, checkpoint: str | None) -> bool: ...
    def previous_owner(self, session: SessionRef, thin: Any) -> ExecutorPort: ...
    # What a node needs to know about a finished task this host's session ran: where its work was, and the branch
    # of its open PR, which the node's worktree goes on from.
    def handover(self, session: SessionRef) -> Handover: ...


def _decided(events: Sequence[Event], request_id: str | None) -> bool:
    # A person's (or the dispatcher's) decision on the node's open request, as opposed to a timer or PR wake.
    return bool(request_id) and any(
        is_approval(e) and e.payload.get("approval_request_id") == request_id and not is_timed_resume(e)
        and e.source != PR_WAKE_SOURCE for e in events)


def _brings_a_task(events: Sequence[Event]) -> bool:
    # The note goes only with a message that has something to do: added to a bare comment it would start a task.
    return any(isinstance(e.payload.get(k), str) and str(e.payload.get(k)).strip()
               for e in target_events(events) for k in ("requirements", "text", "title", "body"))


def _handover_event(events: Sequence[Event], session: SessionRef, executor_id: str, details: Handover) -> Event:
    lines = [
        "## Moved from the control host",
        f"This task began in a {executor_id} session on the control host"
        + (f" (CLI session {session.executor_session_id})" if session.executor_session_id else "")
        + f". {executor_id} now runs only on runner nodes, so the task goes on here in a new session: the earlier "
        "conversation did not come along. If the message refers to something you cannot see, say so in your reply "
        "rather than guess.",
    ]
    if details.text:
        lines.append(details.text)
    first = events[0]
    payload: dict[str, Any] = {"text": "\n\n".join(lines)}
    if details.branch and details.pr_url:
        payload.update(branch=details.branch, pr_url=details.pr_url)
    return Event(inbox_id=first.inbox_id, source=HANDOVER_SOURCE, external_id=f"handover:{session.session_id}",
                 payload=payload, session_id=session.session_id, correlation_key=first.correlation_key)


def _timeout_note(events: Sequence[Event], session: SessionRef | None, timeouts: int, limit: int,
                  seconds: float) -> Event:
    # Sent with the batch again after a Run ended at the time limit: the node's worktree kept that Run's work.
    first = events[0]
    text = ("## The previous run timed out\n"
            f"The previous run of this task stopped at its time limit ({seconds:g}s), {timeouts} time(s) in a row; "
            f"after {limit} it stops and the task waits for a person. The worktree was kept as that run left it: "
            "the commits on this branch and any uncommitted changes are its work. Check `git log` and `git status` "
            "first and go on from there. Do not start over, and do not open another branch or PR.")
    session_id = session.session_id if session is not None else first.session_id
    return Event(inbox_id=first.inbox_id, source=HANDOVER_SOURCE, external_id=f"timeout:{session_id}:{timeouts}",
                 payload={"text": text}, session_id=session_id, correlation_key=first.correlation_key)


class AutonomousRunnerBridge:
    def __init__(
        self,
        *,
        runner: RunnerPort,
        executor_id: str,
        project_key: str,
        timeout_seconds: float = 3600.0,
        node_wait_seconds: float = 60.0,
        node_wait_retry_seconds: int = _DEFAULT_NODE_WAIT_RETRY_SECONDS,
        interactive: bool = False,
        interrupt_poll_interval: float = 0.05,
        namespace: str = _DEFAULT_NAMESPACE,
        on_workspace_finished: Callable[[RunRequest], None] | None = None,
        readonly: bool = False,
        portable: bool = False,
        work_key_for: Callable[[Sequence[Event], SessionRef | None], str] = task_work_key,
        local: ExecutorPort | None = None,
        legacy: PreviousOwner | None = None,
        thin: Any = None,
        delivery: DeliveryConfig | Literal["node"] | None = "node",
        rejoin_wait_seconds: float = _REJOIN_WAIT_SECONDS,
        timeout_limit: int = TIMEOUT_LIMIT,
    ) -> None:
        self._runner = runner
        self._executor_id = executor_id
        self._project_key = project_key
        self._timeout = timeout_seconds
        self._node_wait = node_wait_seconds
        self._node_wait_retry = max(1, int(node_wait_retry_seconds))
        self._interactive = interactive
        self._poll = interrupt_poll_interval
        self._namespace = namespace
        self._on_workspace_finished = on_workspace_finished
        self._readonly = readonly
        self._portable = portable
        self._work_key_for = work_key_for
        self._local = local
        self._legacy = legacy
        self._thin = thin
        # The project's delivery here, sent with every Run: the node delivers by it, not by its own configuration.
        self._delivery: DeliveryConfig | Literal["node"] | None = delivery
        self._spent: set[str] = set()
        self._rejoin_wait = rejoin_wait_seconds
        self._timeout_limit = max(1, timeout_limit)

    @property
    def executor_id(self) -> str:
        return self._executor_id

    async def execute(
        self,
        events: Sequence[Event],
        session: SessionRef | None,
        caps: RunCapabilities,
    ) -> RunOutcome:
        return await self._execute(events, session, caps)

    async def execute_resumable(
        self,
        events: Sequence[Event],
        session: SessionRef | None,
        caps: RunCapabilities,
        run: RunContext,
    ) -> RunOutcome:
        return await self._execute(events, session, caps, run)

    async def resume(
        self,
        events: Sequence[Event],
        session: SessionRef | None,
        caps: RunCapabilities,
        run: RunContext,
    ) -> RunOutcome:
        # A stopped process left this Run on a node that keeps Runs: the same request goes to that node again, which
        # joins the Run or answers with its result. Without a recorded request it never reached such a node and
        # starts over.
        # Read without an await: an interrupt that came in while this process was away must reach the Run on the node
        # (follow_run interrupts it there), not cancel this before it rejoins.
        data, _ = read_state(run.run_dir, _STATE_FORMAT)
        return await self._execute(events, session, caps, run, _sent_run(data))

    async def _execute(
        self,
        events: Sequence[Event],
        session: SessionRef | None,
        caps: RunCapabilities,
        run: RunContext | None = None,
        sent: tuple[RunRequest, str] | None = None,
    ) -> RunOutcome:
        if not events:
            return Silent()

        inbox_id = events[0].inbox_id
        checkpoint = AutonomousCheckpoint.load(session.checkpoint if session else None)
        if session is not None and session.executor_id != self._executor_id:
            # Older sessions may have no binding. The worker selects the holding SDE for a matched approval.
            old_approval = (session.executor_id is None and session.pending_request_id
                            and any(e.payload.get("approval_request_id") == session.pending_request_id for e in events)
                            and (checkpoint is not None or (self._legacy and self._legacy.owns_checkpoint(session.checkpoint))))
            if old_approval:
                session = replace(session, executor_id=self._executor_id)
            else:
                # The task and delegated workspace survive a role change. The previous CLI continuation does not.
                checkpoint = None
                session = replace(session, executor_id=self._executor_id, executor_session_id=None,
                                  checkpoint=None, pending_request_id=None, status="active")
        handover: Event | None = None
        moved = False
        if session and checkpoint is None and (session.checkpoint or session.executor_session_id):
            native = session.executor_session_id or ""
            if not session.checkpoint and native.startswith("autonomous:"):
                session = replace(session, executor_session_id=native.removeprefix("autonomous:"))
            elif not session.checkpoint and not session.pending_request_id and session.status != "suspended":
                # A finished task this host ran before the executor moved to nodes: the host no longer runs it, so
                # the next message goes on in a new session on a node, told what the old one left behind.
                if _brings_a_task(events):
                    details = self._legacy.handover(session) if self._legacy is not None else Handover("")
                    handover = _handover_event(events, session, self._executor_id, details)
                # A no-op event (a bare comment) leaves the host's ID in place, so the handover still comes with
                # the first message that brings work.
                moved = handover is not None
                session = replace(session, executor_session_id=None, status="active")
            elif self._legacy is not None:
                # A task suspended mid-way keeps its owner, which knows what the open request and stage mean: delivery
                # and decisions stay on this host, development turns of a writable node go back to it.
                return await self._legacy.previous_owner(session, self._thin).execute(events, session, caps)
            elif self._local is not None:
                return await self._local.execute(events, session, caps)
            else:
                return Emit(messages=("Original session owner unavailable",), status="failed",
                            session_id=session.session_id)
        work_key = checkpoint.work_key if checkpoint else self._work_key_for(events, session)

        pinned_runner: str | None = None
        inner_checkpoint: str | None = None
        inner_exec_sid: str | None = None
        pending_req_id: str | None = None

        if checkpoint is not None:
            pinned_runner = checkpoint.runner_id
            inner_checkpoint = checkpoint.inner_checkpoint
            inner_exec_sid = checkpoint.inner_executor_session_id
            pending_req_id = checkpoint.pending_request_id
        elif session is not None:
            inner_exec_sid, pinned_runner = _strip_runner_suffix(session.executor_session_id)
            inner_checkpoint = session.checkpoint
            pending_req_id = session.pending_request_id

        # Appended: the task's own first event still names its work_key and route.
        forward_events = [*events, handover] if handover is not None else list(events)
        answering_defer = checkpoint and checkpoint.deferred_key and _answers(events, pending_req_id)
        if checkpoint and checkpoint.pending_events and (checkpoint.waiting_node or answering_defer):
            # The worker settled the input batch on Suspend. A node-wait wake only retries that batch.
            saved = {event.event_id: event for event in checkpoint.pending_events}
            for event in events:
                if is_timed_resume(event) and session and event.payload.get("approval_request_id") == session.pending_request_id:
                    continue
                saved.setdefault(event.event_id, event)
            forward_events = list(saved.values())
        if session is not None:
            session = replace(session, checkpoint=inner_checkpoint, executor_session_id=inner_exec_sid,
                              pending_request_id=pending_req_id)
        timeouts = checkpoint.timeouts if checkpoint else 0
        # The note goes only to the node: a wait keeps the batch as it came, and the next note counts again. A turn
        # resuming the node's own stage (a pending request) goes on from that stage without it: the executor would
        # take the note for a person's follow-up and develop again.
        sent_events = ([*forward_events, _timeout_note(forward_events, session, timeouts, self._timeout_limit,
                                                       self._timeout)]
                       if timeouts and not pending_req_id else forward_events)

        envelope = pack_envelope(
            events=sent_events,
            session=session,
            work_key=work_key,
            delivery=self._delivery,
        )
        # Preserve the destination from the hub input, including across approvals with no channel information.
        notice_route = (checkpoint.notice_route if checkpoint and checkpoint.notice_route is not None
                        else task_reply_route(forward_events, session))
        metadata: dict[str, Any] = {
            AUTONOMOUS_ENVELOPE_KEY: envelope,
            "notice_context": {**notice_route, "executor_id": self._executor_id,
                               "session_id": session.session_id if session else None},
        }
        if pinned_runner:
            metadata[PINNED_RUNNER_KEY] = pinned_runner

        uncertain = checkpoint.uncertain_run_id if checkpoint else None
        sent_before = sent[0] if sent is not None else None
        if sent_before is None and checkpoint and uncertain and checkpoint.uncertain_request is not None:
            try:
                sent_before = RunRequest.from_dict(checkpoint.uncertain_request)
            except (KeyError, TypeError, ValueError):
                sent_before = None
        # Only a request as it was sent may be sent again under its run_id; one rebuilt for an older checkpoint's
        # uncertain run is only good for asking the node for its receipt.
        as_sent = sent_before is not None or not uncertain
        req = sent_before if sent_before is not None else RunRequest(
            run_id=uncertain or new_id("run"),
            namespace=self._namespace,
            project_key=self._project_key,
            owner_scope=inbox_id,
            work_key=work_key,
            executor_id=self._executor_id,
            executor_session_id=inner_exec_sid,
            readonly=self._readonly,
            remote_readonly_ok=self._portable,
            interactive=self._interactive,
            prompt=f"[autonomous:{self._executor_id}] {work_key}",
            timeout_seconds=self._timeout,
            authorize_tools=True,
            autonomous=True,
            metadata=metadata,
        )
        if sent is not None:
            # Detached by a stop: the outcome is that request's, whatever this batch would build now.
            uncertain = req.run_id

        policy = ToolPolicy(permissions=caps.permissions, spent=self._spent)

        # An approval goes with the submission it answers. A Run rejoined after a restart may already have used it, and
        # the spent ones are not kept across processes, so a repeated call is asked again instead of allowed twice.
        if checkpoint and checkpoint.deferred_key and pending_req_id and sent_before is None:
            answers = _answers(forward_events, pending_req_id)
            if answers:
                if all(e.payload.get("approved") is True for e in answers):
                    policy.grants.append(Grant(request_id=pending_req_id, key=checkpoint.deferred_key))
                else:
                    policy.rejected[checkpoint.deferred_key] = "rejected by the approver"

        def deferred_call() -> tuple[str | None, str | None]:
            if policy.deferred:
                call, _ = policy.deferred
                return call.call_id, call_key(call.tool_name, call.args)
            if checkpoint:
                return checkpoint.deferred_id, checkpoint.deferred_key
            return None, None

        def wait_for_node(owner: str | None, unconfirmed: str | None = None, *, offline: Sequence[str] = (),
                          busy: Sequence[str] = (), timed_out: int = timeouts, ran: bool = False) -> Suspend:
            # A Run that went on may have used the approval it carried (N1-A): the next one asks again.
            deferred_id, key = (None, None) if ran else deferred_call()
            wait_cp = AutonomousCheckpoint(
                work_key=work_key,
                runner_id=owner,
                inner_checkpoint=inner_checkpoint,
                inner_executor_session_id=inner_exec_sid,
                pending_request_id=pending_req_id,
                uncertain_run_id=unconfirmed,
                uncertain_request=req.to_dict() if as_sent and unconfirmed == req.run_id else None,
                deferred_id=deferred_id, deferred_key=key,
                notice_route=notice_route,
                waiting_node=True,
                pending_events=tuple(forward_events),
                offline_nodes=tuple(offline),
                busy_nodes=tuple(busy),
                timeouts=timed_out,
            )
            return Suspend(
                request_id=new_id(NODE_RECEIPT_REQUEST if unconfirmed else "node_wait"),
                prompt="",
                session_checkpoint=wait_cp.dump(),
                session_id=session.session_id if session is not None else None,
                executor_session_id=(_tag_runner_suffix(inner_exec_sid, owner) if owner else inner_exec_sid)
                or ("" if moved else None),
                resume_after_seconds=self._node_wait_retry,
            )

        hub = self._runner if isinstance(self._runner, RunnerRelayHub) else None

        def park() -> RunContext | None:
            # Once the hub has sent the Run to a node that keeps Runs, a stop need not wait for it: the request and
            # the node are recorded for the next process, and the wait becomes detachable.
            if run is None or hub is None:
                return None
            runner_id = hub.runner_of(req.run_id)
            if runner_id is None or not hub.keeps_runs(runner_id):
                return None
            try:
                write_state(run.run_dir, {"format": _STATE_FORMAT, "request": req.to_dict(), "runner_id": runner_id})
            except OSError:
                return None  # Nothing recorded for the next process, so a stop waits for this Run as before.
            return run

        stop = asyncio.Event()
        interrupted = False

        async def rejoin(runner_id: str) -> RunResult:
            # The same request to the same node, which joins the Run still going there or answers with its result.
            nonlocal interrupted
            if hub is None:
                raise ValueError("rejoining an autonomous run needs the relay hub")
            if run is not None:
                # Right after a restart the node may not have reconnected yet; its Run's tool calls wait for this.
                with run.detachable():
                    await hub.wait_online(runner_id, self._rejoin_wait)
            task = asyncio.create_task(hub.run(req, authorizer=policy.authorize, rejoin=runner_id))
            interrupted = await follow_run((self._runner,), task, req.run_id, caps, stop, self._poll, park=park)
            return task.result()

        try:
            if sent is not None:
                res = await rejoin(sent[1])
            elif uncertain:
                if not pinned_runner or not isinstance(self._runner, RunnerRelayHub):
                    raise ValueError("missing relay owner for an unconfirmed autonomous run")
                found = await self._runner.recover_run(pinned_runner, uncertain)
                if found is None and sent_before is not None and self._runner.keeps_runs(pinned_runner):
                    # No receipt yet: the Run went on there when the connection dropped (or never arrived), so wait.
                    found = await rejoin(pinned_runner)
                res = found
                if res is None:
                    return Emit(messages=(f"{pinned_runner} has no receipt for {uncertain}. Check its workspace "
                                          "before submitting another task.",), status="failed",
                                session_id=session.session_id if session else None)
            else:
                task = asyncio.create_task(submit_waiting(self._runner, req, policy.authorize, stop, self._node_wait))
                interrupted = await follow_run((self._runner,), task, req.run_id, caps, stop, self._poll, park=park)
                res = task.result()
        except (NodeAffinityOfflineError, AffinityBusyError, NoEligibleRunnerError, RunnerConnectionLostError) as exc:
            # Node offline or busy: wait via timer without firing an approval card or counting as failure.
            wait_runner = pinned_runner
            offline: tuple[str, ...] = ()
            busy: tuple[str, ...] = ()
            if isinstance(exc, NodeAffinityOfflineError):
                wait_runner = exc.runner_id
                offline = () if exc.online else (exc.runner_id,)
                busy = (exc.runner_id,) if exc.busy else ()
            elif isinstance(exc, RunnerConnectionLostError):
                wait_runner = exc.runner_id
                uncertain = exc.run_id
                offline = (exc.runner_id,) if exc.runner_id else ()
            else:
                offline, busy = exc.offline, exc.busy
            return wait_for_node(wait_runner, uncertain, offline=offline, busy=busy)

        if interrupted or (res.status == "interrupted" and not uncertain):
            raise RunCancelled(res.error_summary or "autonomous run interrupted", telemetry=run_telemetry(res))

        if res.status == "refused" and res.error_kind == "rate_limit":
            reason = (res.error_summary or "").partition(":")[0]
            if reason in ("workspace_busy", "slots_full"):
                # The node refused before starting. Keep the approval and retry it on its owner.
                return wait_for_node(res.runner_id if reason == "workspace_busy" else pinned_runner,
                                     busy=(res.runner_id,) if res.runner_id else ())

        if res.status == "timed_out" and not self._readonly:
            # The node keeps the task's worktree as the Run left it (commits and changes alike). The batch goes to
            # the same node again and on from there, until too many Runs in a row ran out of time.
            # A Run that went on from a decision may have used it (N1-A: one approval, one go), and the node's stage
            # would take the same decision again: it stops here like at the limit, the worktree kept.
            used_decision = _decided(forward_events, pending_req_id)
            if timeouts + 1 < self._timeout_limit and not used_decision:
                return replace(wait_for_node(res.runner_id or pinned_runner, timed_out=timeouts + 1, ran=True),
                               telemetry=run_telemetry(res))
            owner = res.runner_id or pinned_runner
            native = _tag_runner_suffix(inner_exec_sid, owner) if owner else inner_exec_sid
            where = f" on {res.runner_id}" if res.runner_id else ""
            summary = res.error_summary or f"autonomous run timed out after {self._timeout:g}s"
            why = ("it went on from an approval, which is not used twice" if used_decision
                   else f"{timeouts + 1} runs in a row ran out of time")
            return Emit(
                messages=(f"[autonomous:{self._executor_id}] {summary}: {why}, so the task stops here. Its "
                          f"worktree{where} keeps the work so far; a message to this task goes on from there.",),
                session_id=session.session_id if session is not None else None,
                # Nodes own the session now: the next message goes to its worktree, not to a handover.
                executor_session_id=f"autonomous:{native}" if native else "",
                status="failed",
                telemetry=run_telemetry(res),
            )

        so = res.structured_output
        if res.status != "succeeded" or not isinstance(so, Mapping) or AUTONOMOUS_OUTCOME_KEY not in so:
            summary = res.error_summary or f"autonomous node {res.runner_id} ended with status={res.status}"
            return Emit(
                messages=(f"[autonomous:{self._executor_id}] {summary}",),
                session_id=session.session_id if session is not None else None,
                status="failed",
                telemetry=run_telemetry(res),
            )

        outcome_raw = cast(Mapping[str, Any], so[AUTONOMOUS_OUTCOME_KEY])
        outcome = deserialize_outcome(outcome_raw, runner_id=res.runner_id)

        if isinstance(outcome, Suspend):
            # N1-A: Node has already freed its slot; wrap its checkpoint with runner_id so Hub SQLite
            # persists it and routes the approved resume back to the exact original node.
            # A separate question in the same run cannot authorize an earlier deferred tool.
            deferred_id, key = deferred_call()
            bound = deferred_id == outcome.request_id and (policy.deferred is not None or uncertain is not None)
            wrapped_cp = AutonomousCheckpoint(
                work_key=work_key,
                runner_id=res.runner_id,
                inner_checkpoint=outcome.session_checkpoint,
                inner_executor_session_id=outcome.executor_session_id,
                pending_request_id=outcome.request_id,
                notice_route=notice_route,
                deferred_id=deferred_id if bound else None, deferred_key=key if bound else None,
                pending_events=tuple(forward_events) if bound else (),
                waiting_node=False,
            )
            return replace(
                outcome,
                session_checkpoint=wrapped_cp.dump(),
                executor_session_id=_tag_runner_suffix(outcome.executor_session_id, res.runner_id) or ("" if moved else None),
                telemetry=outcome.telemetry or RunTelemetry(runner_id=res.runner_id),
            )

        native = _tag_runner_suffix(outcome.executor_session_id, res.runner_id)
        if not native and checkpoint is not None and checkpoint.runner_id:
            # A resumed node turn may end without an ID; the stored one (unprefixed while suspended) is the node's.
            native = _tag_runner_suffix(checkpoint.inner_executor_session_id, checkpoint.runner_id)
        # After a move "" records that nodes own the session even without a continuation, so the host's old CLI
        # session ID is not kept in its place (the worker keeps the stored one when given None).
        owned_native = (f"autonomous:{native}" if native
                        else ("" if moved or checkpoint is not None else None))
        if moved and not native and isinstance(outcome, Emit) and outcome.status in ("failed", "refused"):
            # The node may not have taken the task over (its worktree on the PR's branch, say): None keeps the host's
            # ID, so the next message brings the handover again instead of starting the task afresh.
            owned_native = None
        if isinstance(outcome, Emit):
            should_reclaim = outcome.close_session or (
                outcome.delivery is not None and outcome.delivery.state in ("merged", "abandoned")
            )
            if should_reclaim and not self._readonly and self._on_workspace_finished is not None:
                self._on_workspace_finished(req)
            elif should_reclaim and not self._readonly:
                try:
                    await self._runner.reclaim_workspace(
                        ReclaimRequest(
                            namespace=self._namespace,
                            project_key=self._project_key,
                            owner_scope=inbox_id,
                            work_key=work_key,
                        )
                    )
                except Exception:  # noqa: BLE001
                    pass
            return replace(
                outcome,
                executor_session_id=owned_native,
                telemetry=outcome.telemetry or RunTelemetry(runner_id=res.runner_id),
            )

        return replace(
            outcome,
            executor_session_id=owned_native,
            telemetry=outcome.telemetry or RunTelemetry(runner_id=res.runner_id),
        )
