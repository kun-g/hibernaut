import json

from tests.support.fakes import InMemoryPermission
from tests.support.pr_delivery import DeliveryCase


class TestMergeMethod(DeliveryCase):
    # merge_method in the deployment file is used as written; without it, the first of squash, merge, rebase the
    # repository's GitHub settings allow.

    def merged_with(self, allowed: list[str], **config):
        wt = self.task("task-a", {"calc.py": "x = 1\n"})
        self.state_file.write_text(json.dumps({**self.gh_state(), "merge_allowed": allowed}))
        return self.delivery(auto_merge=True, **config).deliver(self.request(wt), permissions=InMemoryPermission())

    def test_the_configured_method_is_used_without_asking_the_repository(self):
        rec = self.merged_with(["squash", "merge", "rebase"], merge_method="merge")
        self.assertEqual(rec.state, "merged")
        self.assertEqual(self.gh_state()["prs"][0]["method"], ["--merge"])
        self.assertNotIn("repo", [call[0] for call in self.gh_state()["calls"]])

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
