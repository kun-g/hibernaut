import unittest

from agent_runtime.adapters.executor_cli.look_around_triage import pr_repo, task_identity
from tests.support.look_around_triage import TriageCase, drive_key


class TestSameNumberIsNoEvidence(TriageCase, unittest.TestCase):
    def test_prs_numbered_like_the_worktree_but_of_another_task_or_repository_are_not_evidence(self):
        # 2026-12-02: hb-task-195 was tied to hibernaut PR #195, which belongs to another task.
        self.merged("github:o/r#195", 195)
        self.merged(drive_key("evt-77", "F03"), 195, repo="other/r")
        self.merged("task:proj:hibernaut:evt_195", 195)
        key = drive_key("evt-195", "F03")
        wt = self.workspace("task-195", key)
        self.commit(wt, {"docs/plan.md": "plan\n"}, "docs: plan")

        result = self.triage().run()

        self.assertEqual(result.handled, ())
        [ask] = result.decisions
        self.assertNotIn("/pull/195", ask.line())
        self.assertIn("没有找到", ask.recommendation)
        self.assertTrue(wt.is_dir())

    def test_a_stopped_worktree_without_changes_cites_no_pr_of_its_number(self):
        self.merged("github:o/r#195", 195)
        key = drive_key("evt-195", "F03")
        wt = self.workspace("task-195", key)

        [done] = self.triage().run().handled

        self.assertEqual(done.evidence, ())
        self.assertNotIn("/pull/195", done.line())
        self.assertIn("停下", done.reason)
        self.assertFalse(wt.exists())

    def test_a_merged_pr_of_the_worktree_branch_is_evidence(self):
        key = drive_key("evt-195", "F03")
        wt = self.workspace("task-195", key)
        self.prs[("hb/task-195", "merged")] = [{"url": "https://github.com/o/r/pull/203"}]
        self.commit(wt, {"docs/plan.md": "plan\n"}, "docs: plan")

        [ask] = self.triage().run().decisions

        self.assertIn("https://github.com/o/r/pull/203", ask.recommendation)


class TestTaskIdentity(unittest.TestCase):
    def test_the_identity_is_the_drive_file_or_the_issue_with_its_repository(self):
        self.assertEqual(task_identity("forward:user:main:x:gdrive:F03"), "gdrive:F03")
        self.assertEqual(task_identity("forward:hb:forward:user:main:x:gdrive:F03"), "gdrive:F03")
        self.assertEqual(task_identity("proj:hibernaut:sde/github:Kun-G/Hibernaut#183"), "github:kun-g/hibernaut#183")
        self.assertIsNone(task_identity("task:proj:hibernaut:evt_195"))
        self.assertIsNone(task_identity("github-pr:o/r#195"))
        self.assertEqual(pr_repo("https://github.com/Kun-G/Hibernaut/pull/195"), "kun-g/hibernaut")
        self.assertIsNone(pr_repo(""))


if __name__ == "__main__":
    unittest.main()
