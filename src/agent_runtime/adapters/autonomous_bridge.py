# Control Hub executor bridge for v2.0 Autonomous Execution Nodes (N0 + N1-A + N2-A + N3-A).
# Implements ExecutorPort on the Hub: dispatches full Agent tasks (SDEExecutor + Reviewer + PRDelivery + Orca)
# to equalized autonomous Runner nodes via RunnerPort (RunnerRelayHub), relays tool/PR permissions through
# Hub PermissionPort, stores Suspend checkpoints in Hub SQLite while nodes free slots immediately (N1-A),
# and returns resumed turns strictly to the original node.
from __future__ import annotations

import asyncio
from collections.abc import Mapping, Sequence
from dataclasses import replace
from typing import Any, cast

from agent_runtime.adapters.autonomous_protocol import (
    AUTONOMOUS_ENVELOPE_KEY,
    AUTONOMOUS_OUTCOME_KEY,
    AutonomousCheckpoint,
    deserialize_outcome,
    pack_envelope,
)
from agent_runtime.adapters.runner_bridge import (
    ToolPolicy,
    follow_run,
    run_telemetry,
    submit_waiting,
)
from agent_runtime.core.models import (
    Emit,
    Event,
    RunCancelled,
    RunOutcome,
    RunTelemetry,
    SessionRef,
    Silent,
    Suspend,
    is_timed_resume,
    new_id,
)
from agent_runtime.core.ports import RunCapabilities
from runner.protocol import (
    PINNED_RUNNER_KEY,
    ReclaimRequest,
    RunRequest,
    RunResult,
    RunnerPort,
)
from runner.registry import AffinityBusyError, NoEligibleRunnerError, NodeAffinityOfflineError
from runner.transport.relay_hub import RunnerConnectionLostError

_DEFAULT_NAMESPACE = "hb"
_DEFAULT_NODE_WAIT_RETRY_SECONDS = 300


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
    if "@" in session_id:
        return session_id
    return f"{session_id}@{runner_id}"


def _derive_work_key(
    events: Sequence[Event],
    session: SessionRef | None,
    checkpoint: AutonomousCheckpoint | None,
) -> str:
    if checkpoint is not None and checkpoint.work_key:
        return checkpoint.work_key
    if session is not None and session.work_key:
        return session.work_key
    first = events[0]
    if session is not None and session.correlation_key:
        return f"{first.inbox_id}:{session.correlation_key}"
    if first.correlation_key:
        return f"{first.inbox_id}:{first.correlation_key}"
    return f"{first.inbox_id}:{first.event_id}"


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
        self._spent: set[str] = set()

    @property
    def executor_id(self) -> str:
        return self._executor_id

    async def execute(
        self,
        events: Sequence[Event],
        session: SessionRef | None,
        caps: RunCapabilities,
    ) -> RunOutcome:
        if not events:
            return Silent()

        inbox_id = events[0].inbox_id
        checkpoint = AutonomousCheckpoint.load(session.checkpoint if session is not None else None)
        work_key = _derive_work_key(events, session, checkpoint)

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

        forward_events = list(events)
        if checkpoint is not None and checkpoint.waiting_node and checkpoint.pending_events:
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

        envelope = pack_envelope(
            events=forward_events,
            session=session,
            work_key=work_key,
        )
        metadata: dict[str, Any] = {AUTONOMOUS_ENVELOPE_KEY: envelope}
        if pinned_runner:
            metadata[PINNED_RUNNER_KEY] = pinned_runner

        req = RunRequest(
            run_id=new_id("run"),
            namespace=self._namespace,
            project_key=self._project_key,
            owner_scope=inbox_id,
            work_key=work_key,
            executor_id=self._executor_id,
            executor_session_id=inner_exec_sid,
            readonly=False,
            interactive=self._interactive,
            prompt=f"[autonomous:{self._executor_id}] {work_key}",
            timeout_seconds=self._timeout,
            authorize_tools=True,
            autonomous=True,
            metadata=metadata,
        )

        policy = ToolPolicy(permissions=caps.permissions, spent=self._spent)

        stop = asyncio.Event()
        task: asyncio.Task[RunResult] = asyncio.create_task(
            submit_waiting(
                self._runner,
                req,
                policy.authorize,
                stop,
                self._node_wait,
            )
        )
        try:
            interrupted = await follow_run(
                (self._runner,),
                task,
                req.run_id,
                caps,
                stop,
                self._poll,
            )
            res: RunResult = task.result()
        except (NodeAffinityOfflineError, AffinityBusyError, NoEligibleRunnerError, RunnerConnectionLostError) as exc:
            # Node offline or busy: wait via timer without firing an approval card or counting as failure.
            wait_runner = pinned_runner
            if isinstance(exc, NodeAffinityOfflineError):
                wait_runner = exc.runner_id
            elif isinstance(exc, RunnerConnectionLostError):
                wait_runner = exc.runner_id
            wait_cp = AutonomousCheckpoint(
                work_key=work_key,
                runner_id=wait_runner,
                inner_checkpoint=inner_checkpoint,
                inner_executor_session_id=inner_exec_sid,
                pending_request_id=pending_req_id,
                waiting_node=True,
                pending_events=tuple(forward_events),
            )
            return Suspend(
                request_id=new_id("node_wait"),
                prompt="",
                session_checkpoint=wait_cp.dump(),
                session_id=session.session_id if session is not None else None,
                executor_session_id=_tag_runner_suffix(inner_exec_sid, wait_runner) if wait_runner else inner_exec_sid,
                resume_after_seconds=self._node_wait_retry,
            )

        if interrupted or res.status == "interrupted":
            raise RunCancelled(res.error_summary or "autonomous run interrupted", telemetry=run_telemetry(res))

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
            wrapped_cp = AutonomousCheckpoint(
                work_key=work_key,
                runner_id=res.runner_id,
                inner_checkpoint=outcome.session_checkpoint,
                inner_executor_session_id=outcome.executor_session_id,
                pending_request_id=outcome.request_id,
                waiting_node=False,
            )
            return replace(
                outcome,
                session_checkpoint=wrapped_cp.dump(),
                executor_session_id=_tag_runner_suffix(outcome.executor_session_id, res.runner_id),
                telemetry=outcome.telemetry or RunTelemetry(runner_id=res.runner_id),
            )

        if isinstance(outcome, Emit):
            should_reclaim = outcome.close_session or (
                outcome.delivery is not None and outcome.delivery.state in ("merged", "abandoned")
            )
            if should_reclaim:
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
                executor_session_id=_tag_runner_suffix(outcome.executor_session_id, res.runner_id),
                telemetry=outcome.telemetry or RunTelemetry(runner_id=res.runner_id),
            )

        return replace(
            outcome,
            executor_session_id=_tag_runner_suffix(outcome.executor_session_id, res.runner_id),
            telemetry=outcome.telemetry or RunTelemetry(runner_id=res.runner_id),
        )
