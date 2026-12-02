# The SDE develops on a writable node: the node commits in its hb-* worktree and pushes hb/*, this host takes the
# commits into the task's own worktree, and a fix round continues the node's session on the same branch.
from __future__ import annotations

import asyncio
from pathlib import Path

from agent_runtime.core.models import Emit, SessionRef
from tests.support.empty_guidance import empty_project_guidance
from tests.support.sde_on_node import (
    NODE,
    REPORT,
    AllowExcept,
    NodeWorld,
    caps,
    git,
    task,
    temp_root,
    write_and_commit,
)

FIXED = "def divide(a, b):\n    if b == 0:\n        raise ValueError('b')\n    return a / b\n"


def test_the_node_develops_and_this_host_delivers_its_commits() -> None:
    with temp_root() as tmp, empty_project_guidance():
        world = NodeWorld(Path(tmp))

        async def scenario() -> None:
            await world.start()
            try:
                world.set_plan({"calls": write_and_commit("calc.py", FIXED, "reject zero"), "report": REPORT})
                permissions = AllowExcept()
                outcome = await world.sde(world.remote()).execute([task()], None, caps(permissions))
                assert isinstance(outcome, Emit), outcome
                text = outcome.messages[0]
                assert "[sde] delivered" in text
                assert f"Developed on runner {NODE}" in text
                assert "divide rejects zero" in text
                # Every tool call of the node's CLI went through this host's PermissionPort.
                assert permissions.asked == ["sde.launch", "Write", "Bash"]
                assert (outcome.executor_session_id or "").endswith(f"@{NODE}")

                # The branch reached origin under hb/* and this host's task worktree holds the same commit.
                pushed = git(world.origin, "rev-parse", "refs/heads/hb/issue-7")
                workdir = Path(text.split("Workdir: ", 1)[1].splitlines()[0])
                assert git(workdir, "rev-parse", "HEAD") == pushed
                assert git(workdir, "rev-parse", "--abbrev-ref", "HEAD") == "hb/issue-7"
                assert (workdir / "calc.py").read_text() == FIXED
                assert git(world.origin, "for-each-ref", "--format=%(refname)", "refs/heads/main") == "refs/heads/main"
                assert git(world.origin, "rev-parse", "main") != pushed

                start = world.node_calls()[0]
                assert start["kind"] == "start" and Path(start["cwd"]).name == "hb-issue-7"
                assert "divide must reject a zero divisor" in start["prompt"]
                for flag in ("--append-system-prompt", "--json-schema", "--settings"):
                    assert flag in start["argv"]
            finally:
                await world.close()

        asyncio.run(scenario())


def test_a_later_turn_resumes_the_node_session_and_takes_in_the_delivery_commit_first() -> None:
    with temp_root() as tmp, empty_project_guidance():
        world = NodeWorld(Path(tmp))

        async def scenario() -> None:
            await world.start()
            try:
                world.set_plan(
                    {"calls": write_and_commit("calc.py", FIXED, "reject zero"), "report": REPORT},
                    {"calls": write_and_commit("notes.md", "zero is rejected\n", "notes"),
                     "report": {**REPORT, "summary": "notes added"}},
                )
                sde = world.sde(world.remote())
                first = await sde.execute([task()], None, caps(AllowExcept()))
                assert isinstance(first, Emit), first
                workdir = Path(first.messages[0].split("Workdir: ", 1)[1].splitlines()[0])
                # What the delivery step does here: a commit on the task branch, pushed to the same hb/* branch.
                (workdir / "VERSION").write_text("1.1.0\n")
                git(workdir, "add", "-A")
                git(workdir, "commit", "-qm", "Set version 1.1.0")
                git(workdir, "push", "-q", "origin", "HEAD:refs/heads/hb/issue-7")

                session = SessionRef(session_id=first.session_id or "", inbox_id="proj:demo",
                                     correlation_key="github:o/demo#7", executor_id="sde",
                                     executor_session_id=first.executor_session_id)
                second = await sde.execute([task("also note it")], session, caps(AllowExcept()))
                assert isinstance(second, Emit), second
                assert "notes added" in second.messages[0]
                resumed = world.node_calls()
                starts = [c for c in resumed if c["kind"] == "start"]
                assert "--resume" in starts[1]["argv"]
                # The node fast-forwarded to the delivery commit before the turn, so its push was not rejected.
                assert git(world.origin, "log", "--format=%s", "-3", "hb/issue-7").splitlines() == [
                    "notes", "Set version 1.1.0", "reject zero"]
                assert git(workdir, "rev-parse", "HEAD") == git(world.origin, "rev-parse", "hb/issue-7")
            finally:
                await world.close()

        asyncio.run(scenario())
