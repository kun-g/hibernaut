import json

from tests.support.fakes import InMemoryPermission
from tests.support.pr_delivery import DeliveryCase


POLICY = "X Pull request o/r#1 is not mergeable: the base branch policy prohibits the merge.\n"


class TestMergeRefusedByPolicy(DeliveryCase):
    # GitHub also says "not mergeable" for a review or branch policy; only a real conflict merges the base again.

    def test_a_policy_refusal_is_reported_and_the_base_is_not_merged_again(self):
        wt = self.task("task-a", {"calc.py": "x = 1\n"})
        self.state_file.write_text(json.dumps({**self.gh_state(), "fail": {"merge": 1}, "fail_error": POLICY}))
        rec = self.delivery(auto_merge=True).deliver(self.request(wt), permissions=InMemoryPermission())
        self.assertEqual(rec.state, "pr_open")
        self.assertIn("gh pr merge failed", rec.problem)
        self.assertIn("base branch policy prohibits the merge", rec.problem)
        self.assertEqual((rec.handback, rec.base_moves), ({}, 0))
        self.assertFalse(any("could not be merged" in item for item in rec.history), rec.history)
        self.assertEqual(len(self.gh_calls("merge")), 1)

    def test_the_words_of_a_conflict_merge_the_base_again_before_the_next_try(self):
        wt = self.task("task-a", {"calc.py": "x = 1\n"})
        conflict = "X Pull request o/r#1 is not mergeable: the merge commit cannot be cleanly created.\n"
        self.state_file.write_text(json.dumps({**self.gh_state(), "fail": {"merge": 1}, "fail_error": conflict}))
        rec = self.delivery(auto_merge=True).deliver(self.request(wt), permissions=InMemoryPermission())
        self.assertEqual((rec.state, rec.problem, rec.base_moves), ("merged", "", 1))
        self.assertIn("PR #1 could not be merged into origin/main; merging origin/main again", rec.history)
        self.assertEqual(len(self.gh_calls("merge")), 2)
