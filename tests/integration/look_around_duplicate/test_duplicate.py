import unittest

from tests.support.look_around_triage import TriageCase, drive_key

DIVIDE = "def divide(a, b):\n    return a / b\n"


class TestDuplicateRun(TriageCase, unittest.TestCase):
    def test_a_rerun_of_a_drive_task_merged_by_another_pr_is_abandoned_and_reclaimed_with_a_backup_ref(self):
        # hb-task-195 of 2026-12-02: Drive task 03 ran twice, and the other run's PR (#199) is merged.
        merged = self.merged(drive_key("evt-180", "F03"), 199)
        key = drive_key("evt-195", "F03")
        wt = self.workspace("task-195", key)
        head = self.commit(wt, {"calc.py": DIVIDE}, "divide")
        self.push_main({"calc.py": DIVIDE}, "divide (#199)")

        result = self.triage().run()

        [done] = result.handled
        self.assertEqual(result.decisions, ())
        self.assertIn("hb-task-195", done.task)
        self.assertIn("gdrive:F03", done.task)
        self.assertEqual(done.evidence, (merged,))
        self.assertEqual(done.backup, "refs/hb-abandoned/hb/task-195")
        self.assertEqual(self.ref("hb/task-195"), head)
        self.assertFalse(wt.exists())
        self.assertIsNone(self.workspaces.get(key))
        record = self.record(key)
        self.assertEqual((record.state, record.abandon_by, record.abandon_head), ("abandoned", "look-around", head))
        self.assertEqual(self.sessions.get("dev-task-195").status, "closed")
        self.assertEqual(self.pushes(), [])
        line = done.line()
        for part in ("hb-task-195", merged, "refs/hb-abandoned/hb/task-195"):
            self.assertIn(part, line)

    def test_a_second_round_finds_nothing_left(self):
        self.merged(drive_key("evt-180", "F03"), 199)
        wt = self.workspace("task-195", drive_key("evt-195", "F03"))
        self.commit(wt, {"calc.py": DIVIDE}, "divide")
        self.push_main({"calc.py": DIVIDE}, "divide (#199)")
        self.assertEqual(len(self.triage().run().handled), 1)
        again = self.triage().run()
        self.assertEqual((again.handled, again.decisions, again.notes), ((), (), ()))


if __name__ == "__main__":
    unittest.main()
