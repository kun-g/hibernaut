import asyncio
from pathlib import Path

import pytest

from runner.protocol import ReclaimRequest
from tests.support.empty_guidance import empty_project_guidance
from tests.support.node_reclaim import KEY, ReclaimWorld
from tests.support.sde_on_node import INBOX, PROJECT, git


@pytest.mark.parametrize("vouch", [True, False], ids=["delivered-head", "no-vouched-head"])
def test_offline_merge_retries_with_original_git_gates(tmp_path: Path, vouch: bool) -> None:
    async def scenario() -> None:
        w = ReclaimWorld(tmp_path)
        await w.start()
        try:
            workdir = await w.stop_mid_turn()
            head = git(workdir, "rev-parse", "HEAD")
            await w.world.disconnect()
            started = asyncio.Event()

            async def merged():
                started.set()
                return await w.world.remote().reclaim(owner_scope=INBOX, work_key=KEY, merged_head=head if vouch else None)

            gate_key = ReclaimRequest(namespace="hb", project_key=PROJECT, owner_scope=INBOX, work_key=KEY)
            async with w.world.hub.dispatch_gate(gate_key):
                job = asyncio.create_task(merged())
                await started.wait()
                status_before_release = w.node_workspaces()[0]["status"]
            result = await job
            assert status_before_release == "active"
            assert not result.reclaimed
            [row] = w.node_workspaces()
            assert row["status"] == "pending"
            # Closing the session after delivery must preserve the merge proof and its clean-tree gate.
            assert w.reclaimer.request(KEY, owner_scope=INBOX, cause="session closed") == 0
            assert w.reclaimer.request(KEY, owner_scope=None, cause="delivery abandoned") == 0
            assert w.reclaimer.request(KEY, owner_scope=INBOX, cause="last session stopped") == 0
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
            git(workdir, "reset", "--keep", head if vouch else "origin/main")
            [done] = await w.reclaimer.drain_once()
            assert done.reclaimed and not workdir.exists() and not w.node_workspaces()
        finally:
            await w.close()

    with empty_project_guidance():
        asyncio.run(scenario())
