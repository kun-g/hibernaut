from __future__ import annotations

import asyncio

import pytest

from agent_runtime.core.models import PR_WAKE_SOURCE, Event, NewEventPolicy, SessionRef
from tests.support.wake_priority import INBOX, WAITING, build, pr_wake, task


@pytest.mark.parametrize("policy", ["defer", "fold"])
def test_pr_wake_queued_during_a_long_run_goes_before_an_earlier_new_task(policy: NewEventPolicy) -> None:
    worker, inbox, executor = build(policy)
    inbox.append(task("drive-b"))

    async def during(batch: list[str]) -> None:
        if batch == ["drive-b"]:
            inbox.append(task("drive-c"))
            inbox.append(pr_wake())

    executor.during_run = during
    asyncio.run(worker.process_inbox("proj:hibernaut:sde"))

    assert executor.started == [["drive-b"], ["ci-green:1"], ["drive-c"]]


@pytest.mark.parametrize("policy", ["defer", "fold"])
def test_pr_wake_goes_before_a_new_task_claimed_with_the_long_run(policy: NewEventPolicy) -> None:
    worker, inbox, executor = build(policy)
    inbox.append(task("drive-b"))
    inbox.append(task("drive-c"))

    async def during(batch: list[str]) -> None:
        if batch == ["drive-b"]:
            inbox.append(pr_wake())

    executor.during_run = during
    asyncio.run(worker.process_inbox("proj:hibernaut:sde"))

    assert executor.started == [["drive-b"], ["ci-green:1"], ["drive-c"]]


@pytest.mark.parametrize("policy", ["defer", "fold", "interrupt"])
def test_pr_wake_already_queued_behind_a_new_task_runs_first(policy: NewEventPolicy) -> None:
    worker, inbox, executor = build(policy)
    inbox.append(task("drive-c"))
    inbox.append(pr_wake())

    asyncio.run(worker.process_inbox("proj:hibernaut:sde"))

    assert executor.started == [["ci-green:1"], ["drive-c"]]


@pytest.mark.parametrize("policy", ["defer", "fold", "interrupt"])
@pytest.mark.parametrize("correlation_key", [None, "task:pr-a"])
def test_new_task_claimed_with_the_wake_stays_behind_it_after_the_wake_leaves_an_active_session(
    policy: NewEventPolicy, correlation_key: str | None
) -> None:
    worker, inbox, executor = build(policy, correlation_key=correlation_key)
    sessions = worker._sessions  # pyright: ignore[reportPrivateUsage]
    inbox.append(task("drive-c"))
    inbox.append(pr_wake())

    asyncio.run(worker.process_inbox("proj:hibernaut:sde"))

    assert executor.started == [["ci-green:1"], ["drive-c"]]
    assert (woken := sessions.get(WAITING)) is not None and woken.status == "active"
    task_session = inbox.all_events()[0].session_id
    assert task_session not in (None, WAITING)


@pytest.mark.parametrize("policy", ["defer", "fold"])
def test_task_put_back_for_a_second_wake_is_not_taken_into_the_first_woken_session(policy: NewEventPolicy) -> None:
    worker, inbox, executor = build(policy, correlation_key="task:pr-a")
    sessions = worker._sessions  # pyright: ignore[reportPrivateUsage]
    sessions.save(SessionRef(session_id="sess-pr-b", inbox_id=INBOX, executor_id=executor.executor_id,
                             status="suspended", pending_request_id="wait-pr-b"))
    inbox.append(task("drive-c"))
    inbox.append(pr_wake())

    async def during(batch: list[str]) -> None:
        if batch == ["ci-green:1"]:
            inbox.append(Event(inbox_id=INBOX, session_id="sess-pr-b", source=PR_WAKE_SOURCE,
                               external_id="ci-green:2", payload={"approval_request_id": "wait-pr-b"}))

    executor.during_run = during
    asyncio.run(worker.process_inbox("proj:hibernaut:sde"))

    assert executor.started == [["ci-green:1"], ["ci-green:2"], ["drive-c"]]
    task_session = next(e.session_id for e in inbox.all_events() if e.external_id == "drive-c")
    assert task_session not in (None, WAITING, "sess-pr-b")
