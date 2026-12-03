# End to end with the delivery step: the node develops and pushes hb/*, this host merges the base, sets the version,
# pushes the same hb/* branch, opens the PR and merges it, and the node's worktree is reclaimed afterwards.
from __future__ import annotations

import asyncio
from pathlib import Path

from agent_runtime.core.models import Emit
from tests.support.empty_guidance import empty_project_guidance
from tests.support.pr_delivery import DeliveryCase, git
from tests.support.sde_on_node import (
    NODE,
    REPORT,
    AllowExcept,
    NodeWorld,
    PassingReviewer,
    caps,
    task,
    write_and_commit,
)

FIXED = "def divide(a, b):\n    if b == 0:\n        raise ValueError('b')\n    return a / b\n"


class TestSDENodeDelivers(DeliveryCase):
    def test_pr_merged_then_the_node_worktree_is_reclaimed(self) -> None:
        self.enterContext(empty_project_guidance())
        (self.root / "world").mkdir()
        world = NodeWorld(self.root / "world", origin=self.bare)
        reviewer = PassingReviewer()

        async def scenario() -> Emit:
            await world.start()
            try:
                world.set_plan({"calls": write_and_commit("calc.py", FIXED, "reject zero"),
                                "report": {**REPORT, "change_kind": "feature"}})
                sde = world.sde(world.remote(), delivery=self.delivery(auto_merge=True), reviewer=reviewer)
                outcome = await sde.execute([task()], None, caps(AllowExcept()))
                assert isinstance(outcome, Emit), outcome
                # The node worktree is recorded while the task uses it and settled by the merge's reclaim.
                [row] = world.node_workspaces.all()
                assert (row.status, row.runner_id) == ("reclaimed", NODE), row
                assert row.result.startswith("PR merged: "), row.result
                return outcome
            finally:
                await world.close()

        outcome = asyncio.run(scenario())
        text = outcome.messages[0]
        self.assertIn(f"Developed on runner {NODE}", text)
        self.assertIn(f"Runner worktree: reclaimed on {NODE}", text)
        self.assertTrue(outcome.close_session)
        self.assertIn("review=pass after 1 round", text)
        # The review ran here, on the task's own worktree, and saw the node's work.
        self.assertEqual(len(reviewer.seen), 1)
        self.assertEqual(reviewer.seen[0]["calc"], FIXED)
        self.assertEqual(Path(reviewer.seen[0]["workdir"]).resolve().parent, world.host_checkout.parent.resolve())
        pr = self.gh_state()["prs"][0]
        self.assertEqual((pr["head"], pr["state"]), ("hb/issue-7", "MERGED"))
        self.assertEqual(git(self.bare, "show", "main:calc.py"), FIXED.rstrip("\n"))
        self.assertIn('__version__ = "0.5.0"', self.main_file())
        self.assertEqual(self.remote_head("hb/issue-7"), "")
        self.assertFalse((world.node_checkout.parent / "hb-issue-7").exists())
