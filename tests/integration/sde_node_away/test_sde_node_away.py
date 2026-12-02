# docs/runner.md §3: a writable task whose node is away waits for it. Nothing fails and nobody is asked: the task
# suspends on a timer, and the turn runs on the same node once it is back.
from __future__ import annotations

import asyncio
from pathlib import Path

from agent_runtime.core.models import Emit, Event, Suspend
from agent_runtime.adapters.executor_cli.sde import NODE_RETRY_SECONDS
from tests.support.empty_guidance import empty_project_guidance
from tests.support.sde_on_node import REPORT, AllowExcept, NodeWorld, answer, caps, task, temp_root, write_and_commit

FIXED = "def divide(a, b):\n    if b == 0:\n        raise ValueError('b')\n    return a / b\n"


def _timer_wake(outcome: Suspend) -> tuple[list[Event], object]:
    events, session = answer(outcome)
    wake = Event(inbox_id=events[0].inbox_id, source="timer:follow_up", external_id=f"t-{outcome.request_id}",
                 payload={"event_type": "suspend.elapsed", "approval_request_id": outcome.request_id},
                 correlation_key=events[0].correlation_key)
    return [wake], session


def test_a_task_waits_for_its_node_on_a_timer_and_runs_when_it_is_back() -> None:
    with temp_root() as tmp, empty_project_guidance():
        world = NodeWorld(Path(tmp))

        async def scenario() -> None:
            await world.start()
            try:
                world.set_plan({"calls": write_and_commit("calc.py", FIXED, "reject zero"), "report": REPORT})
                sde = world.sde(world.remote(node_wait_seconds=0.3))
                await world.disconnect()
                waiting = await sde.execute([task()], None, caps(AllowExcept()))
                assert isinstance(waiting, Suspend), waiting
                assert waiting.resume_after_seconds == NODE_RETRY_SECONDS
                assert waiting.question_brief is None
                assert "waiting for a runner node" in waiting.prompt
                assert world.node_calls() == []

                # Still away at the next wake: a new timer, still no failure.
                events, session = _timer_wake(waiting)
                again = await sde.execute(events, session, caps(AllowExcept()))  # type: ignore[arg-type]
                assert isinstance(again, Suspend), again
                assert again.resume_after_seconds == NODE_RETRY_SECONDS
                assert again.request_id != waiting.request_id

                await world.connect()
                events, session = _timer_wake(again)
                done = await sde.execute(events, session, caps(AllowExcept()))  # type: ignore[arg-type]
                assert isinstance(done, Emit), done
                assert "[sde] delivered" in done.messages[0]
                starts = [c for c in world.node_calls() if c["kind"] == "start"]
                assert len(starts) == 1
                assert "divide must reject a zero divisor" in starts[0]["prompt"]
            finally:
                await world.close()

        asyncio.run(scenario())
