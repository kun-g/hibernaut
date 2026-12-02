# With bash = "policy" a development turn on a node runs the tools a local SDE runs without asking (Write, Bash, ...,
# and the StructuredOutput call that carries its report)
# even where this host's policy would ask a person about them, as it does for any tool it does not know; a tool the
# local SDE denies (a subagent) is blocked, and a block from the policy still blocks.
from __future__ import annotations

import asyncio
from pathlib import Path

from agent_runtime.core.models import Emit
from tests.support.empty_guidance import empty_project_guidance
from tests.support.sde_on_node import (
    REPORT,
    AllowExcept,
    NodeWorld,
    caps,
    host_log,
    task,
    temp_root,
    write_and_commit,
)

FIXED = "def divide(a, b):\n    if b == 0:\n        raise ValueError('b')\n    return a / b\n"


def test_tools_a_local_sde_runs_are_not_asked_about() -> None:
    with temp_root() as tmp, empty_project_guidance():
        world = NodeWorld(Path(tmp))

        async def scenario() -> None:
            await world.start()
            try:
                calls = [{"tool": "Agent", "args": {"prompt": "help"}}, *write_and_commit("calc.py", FIXED, "reject zero"),
                         {"tool": "StructuredOutput", "args": REPORT}]
                world.set_plan({"calls": calls, "report": REPORT})
                # A policy that knows none of the developer's tools: it defers each one to a person.
                permissions = AllowExcept(deferred=frozenset({"Write", "Bash", "Agent", "StructuredOutput"}))
                outcome = await world.sde(world.remote()).execute([task()], None, caps(permissions))
                assert isinstance(outcome, Emit), outcome
                assert "[sde] delivered" in outcome.messages[0]
                assert host_log(outcome, 1) == ["reject zero"]
                ran = [c["tool"] for c in world.node_calls() if c["kind"] == "ran"]
                assert ran == ["Write", "Bash", "StructuredOutput"]
                denied = [c for c in world.node_calls() if c["kind"] == "denied"]
                assert [c["tool"] for c in denied] == ["Agent"]
            finally:
                await world.close()

        asyncio.run(scenario())
