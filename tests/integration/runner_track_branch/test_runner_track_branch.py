# The branch a bundle-returning Run fast-forwards to is a plain hb/* name; anything else (another namespace, a
# refspec that would write some other ref) is refused before the CLI starts.
from __future__ import annotations

import asyncio
from pathlib import Path

import pytest

from runner.protocol import RunRequest, ToolCall, ToolDecision
from tests.support.sde_on_node import NodeWorld, temp_root


async def _allow(call: ToolCall) -> ToolDecision:
    return ToolDecision(action="allow", reason="test")


@pytest.mark.parametrize("tracked", ["main", "hb/x:refs/heads/main", "+hb/x", "hb/../main"])
def test_a_track_branch_off_hb_is_refused(tracked: str) -> None:
    with temp_root() as tmp:
        world = NodeWorld(Path(tmp))

        async def scenario() -> None:
            try:
                result = await world.daemon.run(RunRequest(
                    run_id="run_track", namespace="hb", project_key="demo", owner_scope="proj:demo", work_key="gh#7",
                    name_hint="issue-7", executor_id="sde", readonly=False, interactive=False, prompt="work",
                    authorize_tools=True, metadata={"return_bundle": True, "track_branch": tracked},
                ), caller_id="hibernaut", authorizer=_allow)
                assert (result.status, result.error_kind) == ("refused", "permission_denied"), result
                assert "track_branch" in (result.error_summary or "")
                assert world.node_calls() == []
            finally:
                await world.close()

        asyncio.run(scenario())
