from __future__ import annotations

import asyncio

import pytest

from agent_runtime.core.models import NewEventPolicy
from tests.support.wake_priority import build, pr_wake, task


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
