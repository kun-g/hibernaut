# Serialization for v2.0 Autonomous Runner Nodes (Control Hub <-> Autonomous Execution Node).
# Keeps Runner protocol business-agnostic (src/runner never imports agent_runtime) by carrying
# Events, SessionRef, RunOutcome (Emit / Suspend / Silent), and Suspend checkpoints as JSON dicts.
from __future__ import annotations

import json
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Any, Final, Literal, Protocol, cast, runtime_checkable

from agent_runtime.adapters.delivery import DeliveryConfig, delivery_settings
from agent_runtime.adapters.session_json import forward_from_json, forward_to_json, task_link_from_json, task_link_to_json
from agent_runtime.core.models import (
    DeliveryOutcome,
    DeliveryState,
    Emit,
    EmitStatus,
    Event,
    EventStatus,
    HANDOVER_SOURCE,
    MergeHold,
    RunOutcome,
    RunTelemetry,
    SessionRef,
    SessionStatus,
    Silent,
    Suspend,
)

AUTONOMOUS_ENVELOPE_KEY: Final = "autonomous_envelope"
AUTONOMOUS_OUTCOME_KEY: Final = "autonomous_outcome"
AUTONOMOUS_CHECKPOINT_KIND: Final = "autonomous_checkpoint"


@dataclass(frozen=True, slots=True)
class Handover:
    # What a node is told about a task this host ran before the executor moved to nodes. The bridge sends it as a
    # HANDOVER_SOURCE event, which no public entrance accepts (INTERNAL_SOURCES).
    text: str
    # The task's open PR and its branch, where the node goes on; "" when it has none, so the node starts afresh.
    branch: str = ""
    pr_url: str = ""


def handover_pr(events: Sequence[Event]) -> tuple[str, str] | None:
    # (branch, PR URL) the task's delivery goes on with, from the bridge's handover note.
    for event in reversed(events):
        if event.source != HANDOVER_SOURCE:
            continue
        branch, url = event.payload.get("branch"), event.payload.get("pr_url")
        if isinstance(branch, str) and branch and isinstance(url, str) and url:
            return branch, url
    return None


@runtime_checkable
class WorkspaceRoute(Protocol):
    def work_key_for(self, events: Sequence[Event], session: SessionRef | None) -> str: ...

    def reads_workspace(self, events: Sequence[Event]) -> bool: ...


@dataclass(frozen=True, slots=True)
class AutonomousCheckpoint:
    # Stored in Hub SQLite SessionRef.checkpoint when an autonomous node suspends (N1-A) or is offline.
    # Preserves the exact runner_id so resumed turns return strictly to the original node with its inner checkpoint.
    work_key: str
    runner_id: str | None = None
    inner_checkpoint: str | None = None
    inner_executor_session_id: str | None = None
    pending_request_id: str | None = None
    uncertain_run_id: str | None = None
    # The request of uncertain_run_id as sent (RunRequest.to_dict()): sent again to runner_id, it joins that Run on a
    # node that keeps Runs, or gets its result. Older checkpoints have none and only ask the node for a receipt.
    uncertain_request: dict[str, Any] | None = None
    notice_route: dict[str, str] | None = None
    deferred_key: str | None = None
    deferred_id: str | None = None
    waiting_node: bool = False
    pending_events: tuple[Event, ...] = ()
    # While waiting_node: the nodes able to take the run that were away, and those online but busy (no free slot, or
    # the task's worktree in use).
    offline_nodes: tuple[str, ...] = ()
    busy_nodes: tuple[str, ...] = ()
    # Runs of this batch that ended at the autonomous time limit in a row; the wait sends the batch again to the same
    # node, whose worktree keeps their work, until the bridge's limit.
    timeouts: int = 0

    def dump(self) -> str:
        return json.dumps(
            {
                "kind": AUTONOMOUS_CHECKPOINT_KIND,
                "work_key": self.work_key,
                "runner_id": self.runner_id,
                "inner_checkpoint": self.inner_checkpoint,
                "inner_executor_session_id": self.inner_executor_session_id,
                "pending_request_id": self.pending_request_id,
                "uncertain_run_id": self.uncertain_run_id,
                **({"uncertain_request": self.uncertain_request} if self.uncertain_request is not None else {}),
                "notice_route": self.notice_route,
                "deferred_key": self.deferred_key,
                "deferred_id": self.deferred_id,
                "waiting_node": self.waiting_node,
                "pending_events": [serialize_event(e) for e in self.pending_events],
                "offline_nodes": list(self.offline_nodes),
                "busy_nodes": list(self.busy_nodes),
                **({"timeouts": self.timeouts} if self.timeouts else {}),
            },
            ensure_ascii=False,
        )

    @classmethod
    def load(cls, raw: str | None) -> AutonomousCheckpoint | None:
        if not raw:
            return None
        try:
            parsed: object = json.loads(raw)
        except (TypeError, ValueError):
            return None
        if not isinstance(parsed, dict):
            return None
        data = cast(dict[str, Any], parsed)
        if data.get("kind") != AUTONOMOUS_CHECKPOINT_KIND:
            return None
        work_key = data.get("work_key")
        if not isinstance(work_key, str) or not work_key:
            return None
        runner_id = data.get("runner_id")
        inner_cp = data.get("inner_checkpoint")
        inner_sid = data.get("inner_executor_session_id")
        req_id = data.get("pending_request_id")
        pending: list[Mapping[str, Any]] = data.get("pending_events", [])
        sent = data.get("uncertain_request")
        return cls(
            work_key=work_key,
            runner_id=runner_id if isinstance(runner_id, str) and runner_id else None,
            inner_checkpoint=inner_cp if isinstance(inner_cp, str) else None,
            inner_executor_session_id=inner_sid if isinstance(inner_sid, str) and inner_sid else None,
            pending_request_id=req_id if isinstance(req_id, str) and req_id else None,
            uncertain_run_id=data.get("uncertain_run_id"),
            uncertain_request=cast(dict[str, Any], sent) if isinstance(sent, dict) else None,
            notice_route=data.get("notice_route"),
            deferred_key=data.get("deferred_key"),
            deferred_id=data.get("deferred_id"),
            waiting_node=bool(data.get("waiting_node", False)),
            pending_events=tuple(deserialize_event(e) for e in pending),
            offline_nodes=_names(data.get("offline_nodes")),
            busy_nodes=_names(data.get("busy_nodes")),
            timeouts=_count(data.get("timeouts")),
        )


def _count(raw: object) -> int:
    return raw if isinstance(raw, int) and not isinstance(raw, bool) and raw > 0 else 0


def _names(raw: object) -> tuple[str, ...]:
    return tuple(str(n) for n in cast(list[object], raw) if n) if isinstance(raw, list) else ()


def serialize_event(event: Event) -> dict[str, Any]:
    return {
        "event_id": event.event_id,
        "inbox_id": event.inbox_id,
        "source": event.source,
        "external_id": event.external_id,
        "payload": dict(event.payload),
        "occurred_at": event.occurred_at,
        "session_id": event.session_id,
        "correlation_key": event.correlation_key,
        "status": event.status,
        "seq": event.seq,
    }


def deserialize_event(raw: Mapping[str, Any]) -> Event:
    payload = raw.get("payload")
    seq_raw = raw.get("seq")
    return Event(
        event_id=str(raw["event_id"]),
        inbox_id=str(raw["inbox_id"]),
        source=str(raw["source"]),
        external_id=str(raw["external_id"]),
        payload=dict(cast(Mapping[str, Any], payload)) if isinstance(payload, Mapping) else {},
        occurred_at=str(raw["occurred_at"]),
        session_id=str(raw["session_id"]) if isinstance(raw.get("session_id"), str) else None,
        correlation_key=str(raw["correlation_key"]) if isinstance(raw.get("correlation_key"), str) else None,
        status=cast(EventStatus, str(raw.get("status", "processing"))),
        seq=int(seq_raw) if isinstance(seq_raw, int) and not isinstance(seq_raw, bool) else None,
    )


def serialize_session(
    session: SessionRef | None,
    *,
    inner_checkpoint: str | None = None,
    inner_executor_session_id: str | None = None,
    pending_request_id: str | None = None,
    work_key: str | None = None,
) -> dict[str, Any] | None:
    if session is None:
        return None
    return {
        "session_id": session.session_id,
        "inbox_id": session.inbox_id,
        "correlation_key": session.correlation_key,
        "executor_id": session.executor_id,
        "executor_session_id": (
            inner_executor_session_id if inner_executor_session_id is not None else session.executor_session_id
        ),
        "status": session.status,
        "work_key": work_key if work_key is not None else session.work_key,
        "checkpoint": inner_checkpoint if inner_checkpoint is not None else session.checkpoint,
        "pending_request_id": (
            pending_request_id if pending_request_id is not None else session.pending_request_id
        ),
        "updated_at": session.updated_at,
        "parent_session_id": session.parent_session_id,
        "task_link": task_link_to_json(session.task_link),
        "forward": forward_to_json(session.forward),
    }


def deserialize_session(raw: Mapping[str, Any] | None) -> SessionRef | None:
    if raw is None:
        return None
    return SessionRef(
        session_id=str(raw["session_id"]),
        inbox_id=str(raw["inbox_id"]),
        correlation_key=str(raw["correlation_key"]) if isinstance(raw.get("correlation_key"), str) else None,
        executor_id=str(raw["executor_id"]) if isinstance(raw.get("executor_id"), str) else None,
        executor_session_id=(
            str(raw["executor_session_id"]) if isinstance(raw.get("executor_session_id"), str) else None
        ),
        status=cast(SessionStatus, str(raw.get("status", "active"))),
        work_key=str(raw["work_key"]) if isinstance(raw.get("work_key"), str) else None,
        checkpoint=str(raw["checkpoint"]) if isinstance(raw.get("checkpoint"), str) else None,
        pending_request_id=(
            str(raw["pending_request_id"]) if isinstance(raw.get("pending_request_id"), str) else None
        ),
        updated_at=str(raw["updated_at"]),
        task_link=task_link_from_json(raw.get("task_link")),
        forward=forward_from_json(raw.get("forward"), str(raw["inbox_id"])),
        parent_session_id=(
            str(raw["parent_session_id"]) if isinstance(raw.get("parent_session_id"), str) else None
        ),
    )


def _serialize_telemetry(telemetry: RunTelemetry | None) -> dict[str, Any] | None:
    if telemetry is None:
        return None
    return {
        "stdout": telemetry.stdout,
        "stderr": telemetry.stderr,
        "exit_code": telemetry.exit_code,
        "error_kind": telemetry.error_kind,
        "runner_id": telemetry.runner_id,
        "runner_log": telemetry.runner_log,
    }


def _deserialize_telemetry(raw: object, *, runner_id: str | None = None) -> RunTelemetry | None:
    if not isinstance(raw, Mapping):
        return RunTelemetry(runner_id=runner_id) if runner_id else None
    data = cast(Mapping[str, Any], raw)
    exit_raw = data.get("exit_code")
    rec_runner = data.get("runner_id")
    return RunTelemetry(
        stdout=str(data.get("stdout", "")),
        stderr=str(data.get("stderr", "")),
        exit_code=exit_raw if isinstance(exit_raw, int) and not isinstance(exit_raw, bool) else None,
        error_kind=str(data["error_kind"]) if isinstance(data.get("error_kind"), str) else None,
        runner_id=runner_id or (rec_runner if isinstance(rec_runner, str) else None),
        runner_log=str(data["runner_log"]) if isinstance(data.get("runner_log"), str) else None,
    )


def _serialize_delivery(delivery: DeliveryOutcome | None) -> dict[str, Any] | None:
    if delivery is None:
        return None
    return {
        "state": delivery.state,
        "pr_url": delivery.pr_url,
        "auto_merge": delivery.auto_merge,
        "hold": delivery.hold,
        "hold_detail": delivery.hold_detail,
    }


def _deserialize_delivery(raw: object) -> DeliveryOutcome | None:
    if not isinstance(raw, Mapping):
        return None
    data = cast(Mapping[str, Any], raw)
    return DeliveryOutcome(
        state=cast(DeliveryState, str(data["state"])),
        pr_url=str(data.get("pr_url", "")),
        auto_merge=bool(data.get("auto_merge", False)),
        hold=cast(MergeHold, str(data.get("hold", ""))),
        hold_detail=str(data.get("hold_detail", "")),
    )


def serialize_outcome(outcome: RunOutcome) -> dict[str, Any]:
    if isinstance(outcome, Emit):
        return {
            "kind": "emit",
            "messages": list(outcome.messages),
            "session_id": outcome.session_id,
            "executor_session_id": outcome.executor_session_id,
            "status": outcome.status,
            "close_session": outcome.close_session,
            "delivery": _serialize_delivery(outcome.delivery),
            "telemetry": _serialize_telemetry(outcome.telemetry),
            "chat_reply": outcome.chat_reply,
        }
    if isinstance(outcome, Suspend):
        return {
            "kind": "suspend",
            "request_id": outcome.request_id,
            "prompt": outcome.prompt,
            "session_checkpoint": outcome.session_checkpoint,
            "session_id": outcome.session_id,
            "executor_session_id": outcome.executor_session_id,
            "telemetry": _serialize_telemetry(outcome.telemetry),
            "resume_after_seconds": outcome.resume_after_seconds,
            "question_brief": outcome.question_brief,
            "digest": outcome.digest,
        }
    return {
        "kind": "silent",
        "executor_session_id": outcome.executor_session_id,
        "telemetry": _serialize_telemetry(outcome.telemetry),
    }


def deserialize_outcome(raw: Mapping[str, Any], *, runner_id: str | None = None) -> RunOutcome:
    kind = str(raw.get("kind", ""))
    telemetry = _deserialize_telemetry(raw.get("telemetry"), runner_id=runner_id)
    if kind == "emit":
        msgs_raw = raw.get("messages", [])
        messages = tuple(str(m) for m in cast(Sequence[object], msgs_raw)) if isinstance(msgs_raw, list) else ()
        return Emit(
            messages=messages,
            session_id=str(raw["session_id"]) if isinstance(raw.get("session_id"), str) else None,
            executor_session_id=(
                str(raw["executor_session_id"]) if isinstance(raw.get("executor_session_id"), str) else None
            ),
            status=cast(EmitStatus, str(raw.get("status", "done"))),
            close_session=bool(raw.get("close_session", False)),
            delivery=_deserialize_delivery(raw.get("delivery")),
            telemetry=telemetry,
            chat_reply=str(raw.get("chat_reply", "")),
        )
    if kind == "suspend":
        resume_raw = raw.get("resume_after_seconds")
        return Suspend(
            request_id=str(raw["request_id"]),
            prompt=str(raw.get("prompt", "")),
            session_checkpoint=str(raw.get("session_checkpoint", "")),
            session_id=str(raw["session_id"]) if isinstance(raw.get("session_id"), str) else None,
            executor_session_id=(
                str(raw["executor_session_id"]) if isinstance(raw.get("executor_session_id"), str) else None
            ),
            telemetry=telemetry,
            resume_after_seconds=(
                int(resume_raw) if isinstance(resume_raw, int) and not isinstance(resume_raw, bool) else None
            ),
            question_brief=str(raw["question_brief"]) if isinstance(raw.get("question_brief"), str) else None,
            digest=bool(raw.get("digest", False)),
        )
    if kind == "silent":
        return Silent(
            executor_session_id=(
                str(raw["executor_session_id"]) if isinstance(raw.get("executor_session_id"), str) else None
            ),
            telemetry=telemetry,
        )
    raise ValueError(f"unknown autonomous outcome kind: {kind!r}")


def pack_envelope(
    *,
    events: Sequence[Event],
    session: SessionRef | None,
    work_key: str,
    inner_checkpoint: str | None = None,
    inner_executor_session_id: str | None = None,
    pending_request_id: str | None = None,
    delivery: DeliveryConfig | Literal["node"] | None = "node",
) -> dict[str, Any]:
    # delivery: the project's delivery on the control host, which the node follows (None: the project has none);
    # "node" sends nothing and leaves the node to its own configuration.
    sent = {} if delivery == "node" else {"delivery": delivery_settings(delivery) if delivery is not None else None}
    return {
        **sent,
        "events": [serialize_event(e) for e in events],
        "session": serialize_session(
            session,
            inner_checkpoint=inner_checkpoint,
            inner_executor_session_id=inner_executor_session_id,
            pending_request_id=pending_request_id,
            work_key=work_key,
        ),
        "work_key": work_key,
    }


def unpack_envelope(raw: Mapping[str, Any]) -> tuple[list[Event], SessionRef | None, str]:
    events_raw = raw.get("events", [])
    if not isinstance(events_raw, list) or not events_raw:
        raise ValueError("autonomous_envelope.events must be a non-empty list")
    events = [deserialize_event(cast(Mapping[str, Any], item)) for item in cast(list[object], events_raw)]
    session_raw = raw.get("session")
    session = deserialize_session(cast(Mapping[str, Any], session_raw)) if isinstance(session_raw, Mapping) else None
    work_key = str(raw.get("work_key", ""))
    if not work_key:
        raise ValueError("autonomous_envelope.work_key must be non-empty")
    return events, session, work_key


def envelope_delivery(raw: Mapping[str, Any]) -> Mapping[str, Any] | Literal["node"] | None:
    # "node": a host from before the host's delivery travelled with the Run sent none.
    if "delivery" not in raw:
        return "node"
    value = raw["delivery"]
    if value is not None and not isinstance(value, Mapping):
        raise ValueError("autonomous_envelope.delivery must be a table or null")
    return cast(Mapping[str, Any] | None, value)
