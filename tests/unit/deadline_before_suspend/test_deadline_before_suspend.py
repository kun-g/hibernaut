from __future__ import annotations

import asyncio
from collections.abc import Sequence
from dataclasses import replace

import pytest

from agent_runtime.core.models import Event, NewEventPolicy, RunOutcome, SessionRef, Silent, Suspend
from agent_runtime.core.ports import RunCapabilities
from agent_runtime.engine.scheduler import TimerScheduler
from tests.support.wake_priority import INBOX, build, task


@pytest.mark.parametrize("policy", ["defer", "fold", "interrupt"])
def test_deadline_enqueued_before_checkpoint_precedes_claimed_new_task(
    policy: NewEventPolicy, monkeypatch: pytest.MonkeyPatch,
) -> None:
    worker, inbox, executor = build(policy)
    inbox.append(replace(task("delivery"), correlation_key="delivery"))
    inbox.append(replace(task("new-task"), correlation_key="new-task"))
    sessions = worker._sessions
    scheduler = TimerScheduler(timers=worker._timers, inbox=inbox)
    save = sessions.save
    runs: list[tuple[str, str]] = []

    def save_after_deadline(session: SessionRef) -> None:
        if session.pending_request_id == "delivery-deadline":
            assert sessions.find_by_request_id("delivery-deadline") is None
            assert scheduler.tick() == 1
        save(session)

    async def execute(events: Sequence[Event], session: SessionRef, caps: RunCapabilities) -> RunOutcome:
        event, = events
        name = event.source if event.source == "timer:follow_up" else event.external_id
        runs.append((name, session.session_id))
        if name == "delivery":
            return Suspend("delivery-deadline", "wait for CI", "checkpoint", resume_after_seconds=0)
        return Silent()

    monkeypatch.setattr(sessions, "save", save_after_deadline)
    monkeypatch.setattr(executor, "execute", execute)
    asyncio.run(worker.process_inbox(INBOX))

    assert [name for name, _ in runs] == ["delivery", "timer:follow_up", "new-task"]
    assert runs[0][1] == runs[1][1] != runs[2][1]
