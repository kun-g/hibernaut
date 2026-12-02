# Commits that would not fit in one relay frame are not sent: the bundle itself over its limit, or the result with
# the bundle over the frame's, fails the turn with the size, and this host's worktree takes in nothing.
from __future__ import annotations

import asyncio
from pathlib import Path

import pytest

from agent_runtime.core.models import Emit
from tests.support.empty_guidance import empty_project_guidance
from tests.support.sde_on_node import REPORT, AllowExcept, NodeWorld, caps, git, task, temp_root, write_and_commit


@pytest.mark.parametrize(("limit", "said"), [
    ("MAX_BUNDLE_BYTES", "over the relay's 64 bytes; nothing was sent"),
    ("MAX_RESULT_BYTES", "the result with its bundle is"),
])
def test_an_oversized_bundle_fails_the_turn_clearly(monkeypatch: pytest.MonkeyPatch, limit: str, said: str) -> None:
    monkeypatch.setattr(f"runner.daemon.{limit}", 64)
    with temp_root() as tmp, empty_project_guidance():
        world = NodeWorld(Path(tmp))

        async def scenario() -> None:
            await world.start()
            try:
                world.set_plan({"calls": write_and_commit("big.txt", "x" * 4096, "big"), "report": REPORT})
                outcome = await world.sde(world.remote()).execute([task()], None, caps(AllowExcept()))
                assert isinstance(outcome, Emit), outcome
                text = outcome.messages[0]
                assert said in text, text
                assert "[sde] delivered" not in text
                assert git(world.host_checkout, "log", "--all", "--format=%s").splitlines() == ["base"]
            finally:
                await world.close()

        asyncio.run(scenario())
