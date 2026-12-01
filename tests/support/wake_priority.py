from __future__ import annotations

from agent_runtime.core.models import PR_WAKE_SOURCE, Event, NewEventPolicy, SessionRef
from agent_runtime.engine.worker import AgentWorker
from tests.support.batch_grouping import _RecordingExecutor
from tests.support.fakes import (
    InMemoryInbox,
    InMemoryLock,
    InMemoryMemoryStore,
    InMemoryOutbox,
    InMemoryPermission,
    InMemorySessionStore,
    InMemoryTimerStore,
)

INBOX = "proj:hibernaut:sde"
WAITING = "sess-pr-a"
REQUEST = "wait-pr-a"


def build(
    policy: NewEventPolicy, *, correlation_key: str | None = None
) -> tuple[AgentWorker, InMemoryInbox, _RecordingExecutor]:
    inbox = InMemoryInbox()
    executor = _RecordingExecutor()
    sessions = InMemorySessionStore()
    # PR A pushed and suspended in delivery_wait, waiting on CI.
    sessions.save(SessionRef(
        session_id=WAITING, inbox_id=INBOX, correlation_key=correlation_key, executor_id=executor.executor_id,
        status="suspended", pending_request_id=REQUEST,
    ))
    worker = AgentWorker(
        worker_id="w1",
        inbox=inbox,
        timers=InMemoryTimerStore(),
        memory=InMemoryMemoryStore(),
        permissions=InMemoryPermission(),
        outbox=InMemoryOutbox(),
        executor=executor,
        lock=InMemoryLock(),
        sessions=sessions,
        new_event_policy=policy,
    )
    return worker, inbox, executor


def task(external_id: str) -> Event:
    return Event(inbox_id=INBOX, source="test", external_id=external_id, payload={"text": external_id})


def pr_wake() -> Event:
    return Event(
        inbox_id=INBOX, session_id=WAITING, source=PR_WAKE_SOURCE, external_id="ci-green:1",
        payload={"approval_request_id": REQUEST},
    )
