import asyncio
from pathlib import Path

from tests.support.empty_guidance import empty_project_guidance
from tests.support.node_reclaim import KEY, ReclaimWorld
from tests.support.sde_on_node import INBOX, git


def test_offline_merge_retries_with_original_git_gates(tmp_path: Path) -> None:
    async def scenario() -> None:
        w = ReclaimWorld(tmp_path)
        await w.start()
        try:
            workdir = await w.stop_mid_turn()
            head = git(workdir, "rev-parse", "HEAD")
            await w.world.disconnect()
            result = await w.world.remote().reclaim(owner_scope=INBOX, work_key=KEY, merged_head=head)
            assert not result.reclaimed
            [row] = w.node_workspaces()
            assert row["status"] == "pending"
            # Closing the session after delivery must preserve the merge proof and its clean-tree gate.
            w.reclaimer.request(KEY, owner_scope=INBOX, cause="session closed")
            await w.world.connect()
            [blocked] = await w.reclaimer.drain_once()
            assert not blocked.reclaimed and "dirty_working_tree" in blocked.reason
            assert (workdir / "notes.txt").read_text() == "left behind\n"
            git(workdir, "add", "notes.txt")
            git(workdir, "commit", "-qm", "undelivered notes")
            [diverged] = await w.reclaimer.drain_once()
            assert not diverged.reclaimed and "unpushed_commits" in diverged.reason
            # Keep the extra commit on its own branch, then put the task back at its delivered HEAD.
            git(workdir, "branch", "saved-notes")
            git(workdir, "reset", "--keep", head)
            [done] = await w.reclaimer.drain_once()
            assert done.reclaimed and not workdir.exists() and not w.node_workspaces()
        finally:
            await w.close()

    with empty_project_guidance():
        asyncio.run(scenario())
