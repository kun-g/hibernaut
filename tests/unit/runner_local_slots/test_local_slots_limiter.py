# This host is one Runner with its own slots ([runner.local] max_concurrent). Runs sent to relay nodes take none of
# them; a run that falls back to this host takes one, first come first served with local work queued in the pool.
import asyncio
from collections.abc import Callable, Coroutine
from typing import Any

import pytest

from agent_runtime.app.concurrency import ConcurrencyLimiter, ConcurrencyLimits, LimitKeys

REMOTE = "remote-claude"


def aio(fn: Callable[[], Coroutine[Any, Any, None]]) -> Callable[[], None]:
    def test() -> None:
        asyncio.run(fn())

    test.__name__ = fn.__name__
    return test


def limiter(slots: int = 1, **limits: object) -> ConcurrencyLimiter:
    return ConcurrencyLimiter(slots, ConcurrencyLimits(remote_executors=frozenset({REMOTE}), **limits))  # type: ignore[arg-type]


def test_remote_runs_take_no_local_slot():
    lim = limiter(1)
    assert lim.try_acquire("local-1", project_key=None, executor_key="claude")
    assert not lim.available("local-2", project_key=None, executor_key="claude")
    for n in range(5):
        assert lim.try_acquire(f"ro-{n}", project_key=None, executor_key=REMOTE)
    assert lim.local_active == 1
    # A remote run ending never makes room for local work.
    lim.release("ro-0")
    assert not lim.available("local-2", project_key=None, executor_key="claude")
    lim.release("local-1")
    assert lim.try_acquire("local-2", project_key=None, executor_key="claude")


def test_policy_limits_still_count_remote_runs():
    lim = limiter(4, executors={REMOTE: 2}, projects={"a": 3})
    assert lim.try_acquire("ro-1", project_key="a", executor_key=REMOTE)
    assert lim.try_acquire("ro-2", project_key="a", executor_key=REMOTE)
    assert not lim.try_acquire("ro-3", project_key="b", executor_key=REMOTE)
    assert lim.try_acquire("local", project_key="a", executor_key="claude")
    assert not lim.try_acquire("local-2", project_key="a", executor_key="claude")


def test_the_pool_scans_a_full_host_only_while_remote_work_can_still_start():
    assert limiter(1).try_acquire("x", project_key=None, executor_key="claude")
    full = ConcurrencyLimiter(1, ConcurrencyLimits())
    assert full.try_acquire("x", project_key=None, executor_key="claude") and full.saturated()
    lim = limiter(1)
    assert lim.try_acquire("x", project_key=None, executor_key="claude") and not lim.saturated()


def test_a_slot_held_for_one_side_does_not_cover_work_of_the_other():
    lim = limiter(2)
    assert lim.try_acquire("ro", project_key=None, executor_key=REMOTE, agent_key=REMOTE)
    assert lim.try_acquire("chat", project_key=None, executor_key="claude", agent_key="claude")
    assert lim.admits("ro", LimitKeys(None, REMOTE, REMOTE))
    assert not lim.admits("ro", LimitKeys(None, "claude", "claude"))
    assert not lim.admits("ro", LimitKeys(None, None, None))
    assert lim.admits("chat", LimitKeys(None, "claude", "claude"))
    assert not lim.admits("chat", LimitKeys(None, REMOTE, REMOTE))
    # Outside the pool there is no slot to compare with.
    assert lim.admits("elsewhere", LimitKeys(None, "claude", "claude"))


async def _slot(lim: ConcurrencyLimiter, stop: asyncio.Event | None = None):
    return await lim.host_slot(stop or asyncio.Event())


@aio
async def test_a_fallen_back_run_takes_a_free_local_slot_at_once():
    lim = limiter(1)
    release = await asyncio.wait_for(_slot(lim), 1)
    assert release is not None and lim.local_active == 1
    assert not lim.available("local", project_key=None, executor_key="claude")
    release()
    assert lim.local_active == 0
    release()  # idempotent
    assert lim.local_active == 0


@aio
async def test_a_fallen_back_run_waits_for_local_work_and_gets_the_freed_slot():
    lim = limiter(1)
    assert lim.try_acquire("sde", project_key=None, executor_key="sde")
    waiting = asyncio.create_task(_slot(lim))
    await asyncio.sleep(0.01)
    assert not waiting.done()
    lim.release("sde")
    release = await asyncio.wait_for(waiting, 1)
    assert release is not None and lim.local_active == 1
    # Local work queued after the ticket waits behind it.
    seq = lim.next_seq()
    assert not lim.available("sde-2", project_key=None, executor_key="sde", since=seq)
    release()
    assert lim.available("sde-2", project_key=None, executor_key="sde", since=seq)


@aio
async def test_local_work_queued_before_the_ticket_goes_first():
    lim = limiter(1)
    assert lim.try_acquire("sde", project_key=None, executor_key="sde")
    queued = lim.next_seq()
    lim.attach_queue(lambda: queued)
    waiting = asyncio.create_task(_slot(lim))
    await asyncio.sleep(0.01)
    lim.release("sde")
    await asyncio.sleep(0.01)
    assert not waiting.done()
    assert lim.try_acquire("sde-2", project_key=None, executor_key="sde", since=queued)
    lim.attach_queue(lambda: None)
    lim.release("sde-2")
    assert await asyncio.wait_for(waiting, 1) is not None


@aio
async def test_tickets_are_served_in_order():
    lim = limiter(1)
    assert lim.try_acquire("sde", project_key=None, executor_key="sde")
    order: list[str] = []

    async def take(name: str) -> None:
        release = await _slot(lim)
        assert release is not None
        order.append(name)
        await asyncio.sleep(0.01)
        release()

    tasks = [asyncio.create_task(take(n)) for n in ("a", "b", "c")]
    await asyncio.sleep(0.01)
    lim.release("sde")
    await asyncio.wait_for(asyncio.gather(*tasks), 2)
    assert order == ["a", "b", "c"] and lim.local_active == 0


@aio
async def test_an_interrupted_wait_holds_nothing():
    lim = limiter(1)
    assert lim.try_acquire("sde", project_key=None, executor_key="sde")
    stop = asyncio.Event()
    waiting = asyncio.create_task(_slot(lim, stop))
    await asyncio.sleep(0.01)
    stop.set()
    assert await asyncio.wait_for(waiting, 1) is None
    lim.release("sde")
    assert lim.local_active == 0
    assert lim.try_acquire("sde-2", project_key=None, executor_key="sde", since=lim.next_seq())


@aio
async def test_more_slots_on_reconfigure_serve_waiting_tickets():
    lim = limiter(1)
    assert lim.try_acquire("sde", project_key=None, executor_key="sde")
    waiting = asyncio.create_task(_slot(lim))
    await asyncio.sleep(0.01)
    lim.reconfigure(2, ConcurrencyLimits(remote_executors=frozenset({REMOTE})))
    assert await asyncio.wait_for(waiting, 1) is not None
    assert lim.local_active == 2


def test_local_slots_must_be_positive():
    with pytest.raises(ValueError):
        limiter(1).reconfigure(0)
