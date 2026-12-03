import json

from tests.support.fakes import InMemoryPermission
from tests.support.pr_delivery import DeliveryCase


class TestMergeMethodFromTheRepository(DeliveryCase):
    # How a PR is merged is the project's own GitHub setting, not a deployment key: the first it allows of
    # squash, merge, rebase.

    def merged_with(self, allowed: list[str]):
        wt = self.task("task-a", {"calc.py": "x = 1\n"})
        self.state_file.write_text(json.dumps({**self.gh_state(), "merge_allowed": allowed}))
        return self.delivery(auto_merge=True).deliver(self.request(wt), permissions=InMemoryPermission())

    def test_squash_when_the_repository_allows_it(self):
        rec = self.merged_with(["squash", "merge", "rebase"])
        self.assertEqual(rec.state, "merged")
        self.assertEqual(self.gh_state()["prs"][0]["method"], ["--squash"])
        self.assertIn(["repo", "view", "o/r", "--json", "squashMergeAllowed,mergeCommitAllowed,rebaseMergeAllowed"],
                      self.gh_state()["calls"])

    def test_a_merge_commit_when_the_repository_allows_only_that(self):
        rec = self.merged_with(["merge", "rebase"])
        self.assertEqual(rec.state, "merged")
        self.assertEqual(self.gh_state()["prs"][0]["method"], ["--merge"])

    def test_a_repository_that_allows_no_method_is_reported_and_nothing_is_merged(self):
        rec = self.merged_with([])
        self.assertEqual(rec.state, "pr_open")
        self.assertIn("allows no merge method", rec.problem)
        self.assertEqual(self.gh_calls("merge"), [])
