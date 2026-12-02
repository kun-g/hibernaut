# A tool call deferred on the node suspends the SDE task for a person, as RunnerExecutorBridge does: approving lets
# that exact call through once and the developer continues; with runner.sde.bash = "defer" every Bash call asks.
from __future__ import annotations

import asyncio
import json
from pathlib import Path

from agent_runtime.core.models import Emit, Suspend
from tests.support.empty_guidance import empty_project_guidance
from tests.support.sde_on_node import (
    NODE,
    REPORT,
    AllowExcept,
    NodeWorld,
    answer,
    caps,
    git,
    task,
    temp_root,
    write_and_commit,
)

FIXED = "def divide(a, b):\n    if b == 0:\n        raise ValueError('b')\n    return a / b\n"


def test_bash_asks_a_person_and_an_approval_lets_that_call_run_once() -> None:
    with temp_root() as tmp, empty_project_guidance():
        world = NodeWorld(Path(tmp))

        async def scenario() -> None:
            await world.start()
            try:
                calls = write_and_commit("calc.py", FIXED, "reject zero")
                world.set_plan({"calls": calls, "report": REPORT}, {"calls": calls[1:], "report": REPORT})
                # The policy allows Bash; bash = "defer" still asks a person.
                sde = world.sde(world.remote(bash="defer"))
                asked = await sde.execute([task()], None, caps(AllowExcept()))
                assert isinstance(asked, Suspend), asked
                assert asked.resume_after_seconds is None
                assert asked.question_brief is None  # a permission goes to a person, not to a dispatcher
                assert "准备执行 Bash" in asked.prompt and "git add -A" in asked.prompt
                assert NODE in asked.prompt
                # The Write ran and the Bash did not (the run is stopped on the defer, maybe before the CLI logs it).
                assert [c["kind"] for c in world.node_calls()][:2] == ["start", "ran"]
                assert [c["tool"] for c in world.node_calls() if c["kind"] == "ran"] == ["Write"]

                events, session = answer(asked, approved=True)
                done = await sde.execute(events, session, caps(AllowExcept()))
                assert isinstance(done, Emit), done
                assert "[sde] delivered" in done.messages[0]
                ran = [c for c in world.node_calls() if c["kind"] == "ran"]
                assert [c["tool"] for c in ran] == ["Write", "Bash"]
                resumed = [c for c in world.node_calls() if c["kind"] == "start"][1]
                assert "--resume" in resumed["argv"]
                assert "审批结果：已批准" in resumed["prompt"]
                assert git(world.origin, "log", "--format=%s", "-1", "hb/issue-7") == "reject zero"
            finally:
                await world.close()

        asyncio.run(scenario())


def test_a_rejected_call_is_blocked_for_the_next_turn_and_the_task_goes_on() -> None:
    with temp_root() as tmp, empty_project_guidance():
        world = NodeWorld(Path(tmp))

        async def scenario() -> None:
            await world.start()
            try:
                calls = write_and_commit("calc.py", FIXED, "reject zero")
                world.set_plan({"calls": calls, "report": REPORT}, {"calls": [calls[1]], "report": REPORT},
                               {"calls": [calls[1]], "report": REPORT})
                sde = world.sde(world.remote(bash="defer"))
                asked = await sde.execute([task()], None, caps(AllowExcept()))
                assert isinstance(asked, Suspend), asked
                state = json.loads(asked.session_checkpoint)["sde"]
                assert state["stage"] == "tool_pending" and state["tool_defer"]["tool_name"] == "Bash"
                events, session = answer(asked, approved=False, comment="不要提交")
                after = await sde.execute(events, session, caps(AllowExcept()))
                starts = [c for c in world.node_calls() if c["kind"] == "start"]
                assert "审批结果：已拒绝" in starts[1]["prompt"] and "不要提交" in starts[1]["prompt"]
                # In that turn the same call is refused on the node without asking anybody.
                denied = [c["reason"] for c in world.node_calls() if c["kind"] == "denied"]
                assert any("rejected by the approver: 不要提交" in reason for reason in denied), denied
                # The node kept the Write uncommitted and pushed nothing of it: the SDE sends the developer back once,
                # and that turn's Bash is a new call to ask about (the rejection held for one turn only).
                assert "uncommitted changes in the worktree on runner" in starts[2]["prompt"]
                assert isinstance(after, Suspend), after
                assert "准备执行 Bash" in after.prompt
            finally:
                await world.close()

        asyncio.run(scenario())
