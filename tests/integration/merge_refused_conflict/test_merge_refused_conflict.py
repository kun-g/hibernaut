from unittest.mock import patch

from agent_runtime.core.models import Emit
from tests.support.pr_delivery import git
from tests.support.sde_delivery import MAIN_CALC, MERGE_MAIN, PASS, RESOLVED, SDEDeliveryCase, TASK_CALC, dev, event


class TestMergeRefusedForAConflict(SDEDeliveryCase):
    # CI passed, then main moved and GitHub refuses the merge ("the merge commit cannot be cleanly created"): the
    # developer merges main and the merge is retried, nobody is asked.

    async def test_the_developer_merges_main_and_the_merge_is_retried(self):
        self.set_plan(sde=[dev({"calc.py": TASK_CALC}),
                           {**dev({"calc.py": RESOLVED}, commit="merge origin/main"), "run": MERGE_MAIN}],
                      reviewer=[PASS, PASS])
        delivery = self.delivery(auto_merge=True)
        waits: list[str] = []

        def passed(req, rec, cwd, is_interrupted):
            waits.append(rec.head_sha)
            if len(waits) == 1:
                # Lands after CI passed and before the merge, as PR #88 did before auradesk PR #90.
                self.push_main({"calc.py": MAIN_CALC}, message="divide returns b")
            return "passed"

        with patch.object(delivery, "_wait_for_ci", side_effect=passed):
            outcome = await self.executor(delivery=delivery).execute([event(self.payload())], None, self.caps)
        assert isinstance(outcome, Emit), outcome
        text = outcome.messages[0]
        self.assertIn("Delivery: merged", text)
        self.assertIn("Delivery hand-back 1 of 2: merging origin/main conflicts in calc.py", text)
        self.assertIn("PR #1 could not be merged into origin/main; merging origin/main again", text)
        self.assertIn("## Delivery handed back: merging origin/main conflicts", self.calls("sde")[1]["prompt"])
        self.assertEqual(len(self.calls("reviewer")), 2)
        self.assertEqual(self.gh_state()["prs"][0]["state"], "MERGED")
        self.assertEqual(git(self.bare, "show", "main:calc.py"), RESOLVED.strip())
