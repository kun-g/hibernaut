# What crosses between this host and the node between turns: a dirty turn goes back to commit before anything is
# taken in, an answer to a deferred call outlives a node outage, and commits made here reach the node first.
from __future__ import annotations

import asyncio
import json
from pathlib import Path

from agent_runtime.adapters.executor_cli.sde import NODE_RETRY_SECONDS
from agent_runtime.core.models import Emit, SessionRef, Suspend
from tests.support.empty_guidance import empty_project_guidance
from tests.support.sde_on_node import (
    REPORT,
    AllowExcept,
    NodeWorld,
    answer,
    caps,
    git,
    task,
    temp_root,
    timer_wake,
    write_and_commit,
)

FIXED = "def divide(a, b):\n    if b == 0:\n        raise ValueError('b')\n    return a / b\n"


def _workdir(outcome: Emit) -> Path:
    return Path(outcome.messages[0].split("Workdir: ", 1)[1].splitlines()[0])


def test_a_turn_that_committed_part_and_left_changes_is_sent_back_to_commit() -> None:
    with temp_root() as tmp, empty_project_guidance():
        world = NodeWorld(Path(tmp))

        async def scenario() -> None:
            await world.start()
            try:
                world.set_plan(
                    {"calls": [*write_and_commit("calc.py", FIXED, "reject zero"),
                               {"tool": "Write", "args": {"file_path": "notes.md", "content": "zero\n"}}],
                     "report": REPORT},
                    {"calls": write_and_commit("notes.md", "zero\n", "notes")[1:], "report": REPORT},
                )
                done = await world.sde(world.remote()).execute([task()], None, caps(AllowExcept()))
                assert isinstance(done, Emit), done
                assert "[sde] delivered" in done.messages[0]
                starts = [c for c in world.node_calls() if c["kind"] == "start"]
                assert "uncommitted changes in the worktree on runner" in starts[1]["prompt"]
                assert git(world.origin, "log", "--format=%s", "-2", "hb/issue-7").splitlines() == [
                    "notes", "reject zero"]
                assert (_workdir(done) / "notes.md").read_text() == "zero\n"
            finally:
                await world.close()

        asyncio.run(scenario())


def test_an_approval_given_while_the_node_is_away_is_used_when_it_is_back() -> None:
    with temp_root() as tmp, empty_project_guidance():
        world = NodeWorld(Path(tmp))

        async def scenario() -> None:
            await world.start()
            try:
                calls = write_and_commit("calc.py", FIXED, "reject zero")
                world.set_plan({"calls": calls, "report": REPORT}, {"calls": calls[1:], "report": REPORT})
                sde = world.sde(world.remote(bash="defer", node_wait_seconds=0.3))
                asked = await sde.execute([task()], None, caps(AllowExcept()))
                assert isinstance(asked, Suspend) and asked.resume_after_seconds is None, asked

                await world.disconnect()
                events, session = answer(asked, approved=True)
                waiting = await sde.execute(events, session, caps(AllowExcept()))
                assert isinstance(waiting, Suspend), waiting
                assert waiting.resume_after_seconds == NODE_RETRY_SECONDS
                assert json.loads(waiting.session_checkpoint)["sde"]["tool_access"]["grants"]

                await world.connect()
                events, session = timer_wake(waiting)
                done = await sde.execute(events, session, caps(AllowExcept()))
                # The approved Bash ran without a second card.
                assert isinstance(done, Emit), done
                assert "[sde] delivered" in done.messages[0]
                assert git(world.origin, "log", "--format=%s", "-1", "hb/issue-7") == "reject zero"
            finally:
                await world.close()

        asyncio.run(scenario())


def test_commits_made_on_this_host_reach_the_node_before_its_next_turn() -> None:
    with temp_root() as tmp, empty_project_guidance():
        world = NodeWorld(Path(tmp))

        async def scenario() -> None:
            await world.start()
            try:
                world.set_plan(
                    {"calls": write_and_commit("calc.py", FIXED, "reject zero"), "report": REPORT},
                    {"calls": write_and_commit("notes.md", "zero\n", "notes"), "report": REPORT},
                )
                sde = world.sde(world.remote())
                first = await sde.execute([task()], None, caps(AllowExcept()))
                assert isinstance(first, Emit), first
                workdir = _workdir(first)
                # A delivery step that committed here and stopped before pushing (its checks failed).
                (workdir / "VERSION").write_text("1.1.0\n")
                git(workdir, "add", "-A")
                git(workdir, "commit", "-qm", "Set version 1.1.0")

                session = SessionRef(session_id=first.session_id or "", inbox_id="proj:demo",
                                     correlation_key="github:o/demo#7", executor_id="sde",
                                     executor_session_id=first.executor_session_id)
                second = await sde.execute([task("fix the check")], session, caps(AllowExcept()))
                assert isinstance(second, Emit), second
                assert git(world.origin, "log", "--format=%s", "-3", "hb/issue-7").splitlines() == [
                    "notes", "Set version 1.1.0", "reject zero"]
                assert git(workdir, "rev-parse", "HEAD") == git(world.origin, "rev-parse", "hb/issue-7")
            finally:
                await world.close()

        asyncio.run(scenario())
