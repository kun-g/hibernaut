import asyncio
from pathlib import Path

from runner import worktree
from tests.support.empty_guidance import empty_project_guidance
from tests.support.node_reclaim import FIXED, KEY, ReclaimWorld
from tests.support.sde_on_node import INBOX, git


def test_oversized_leftovers_survive_retries(tmp_path: Path, monkeypatch) -> None:
    async def scenario() -> None:
        w = ReclaimWorld(tmp_path)
        await w.start()
        try:
            workdir = await w.stop_mid_turn()
            monkeypatch.setattr(worktree, "MAX_BUNDLE_BYTES", 1)
            w.reclaimer.request(KEY, owner_scope=INBOX, cause="session closed")
            for attempt in (1, 2):
                [outcome] = await w.reclaimer.drain_once()
                assert not outcome.reclaimed and "leftovers_too_large" in outcome.reason
                [row] = w.world.node_workspaces.pending()
                assert row.attempts == attempt and w.node_record() is not None
                assert git(workdir, "show", "HEAD:notes.txt") == "left behind"
                assert git(workdir, "show", "HEAD:calc.py") == FIXED.rstrip()
        finally:
            await w.close()

    with empty_project_guidance():
        asyncio.run(scenario())
