import unittest

from tests.support.look_around_triage import TriageCase, drive_key


class TestChangeNotOnMain(TriageCase, unittest.TestCase):
    def test_a_rerun_with_a_commit_main_lacks_is_kept_and_left_to_kun(self):
        # hb-task-194 of 2026-12-02: a second run of Drive task 01 (done by #192), with a doc commit main lacks.
        merged = self.merged(drive_key("evt-190", "F01"), 192)
        key = drive_key("evt-194", "F01")
        wt = self.workspace("task-194", key)
        head = self.commit(wt, {"docs/notes.md": "# Notes\n"}, "docs: record the drive task")

        result = self.triage().run()

        self.assertEqual(result.handled, ())
        [ask] = result.decisions
        self.assertIn("hb-task-194", ask.task)
        self.assertIn("docs: record the drive task", ask.question)
        self.assertIn(head[:7], ask.question)
        self.assertIn(merged, ask.recommendation)
        line = ask.line()
        self.assertIn("推荐", line)
        # Left exactly as it was: worktree, branch, session and delivery.
        self.assertTrue(wt.is_dir())
        self.assertEqual(self.workspaces.get(key).status, "ready")
        self.assertEqual(self.sessions.get("dev-task-194").status, "active")
        self.assertEqual(self.record(key).state, "local")
        self.assertEqual(self.ref("hb/task-194"), "")

    def test_uncommitted_changes_are_left_to_kun_too(self):
        key = drive_key("evt-201", "F07")
        wt = self.workspace("task-201", key, session="")
        (wt / "scratch.txt").write_text("wip\n")

        result = self.triage().run()

        self.assertEqual(result.handled, ())
        [ask] = result.decisions
        self.assertIn("未提交", ask.question)
        self.assertTrue((wt / "scratch.txt").exists())


if __name__ == "__main__":
    unittest.main()
