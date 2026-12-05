from tests.support.look_around_triage import TriageCase
from tests.support.pr_delivery import git


class TestFailedFetch(TriageCase):
    def test_a_stale_main_cannot_authorize_reclaim_for_any_workspace_in_the_checkout(self):
        worktrees = [self.workspace(name, name) for name in ("first", "second")]
        for wt in worktrees:
            self.commit(wt, {"feature.txt": "change\n"}, "local feature")
        self.push_main({"feature.txt": "change\n"}, "squash feature")
        git(self.primary, "fetch", "origin", "main")
        git(self.seed, "revert", "--no-edit", "HEAD")
        git(self.seed, "push", "origin", "main")
        git(self.primary, "remote", "set-url", "origin", str(self.root / "offline"))

        triage = self.triage()
        result = triage.run()

        self.assertEqual((result.handled, result.decisions), ((), ()))
        self.assertEqual(len([c for c in self.commands if c[:2] == ["git", "fetch"]]), 1)
        self.assertCountEqual(result.notes, [
            f"{wt.name}（{name}）：更新 origin/main 失败，保留工作区，下次巡视再检查"
            for name, wt in zip(("first", "second"), worktrees, strict=True)
        ])
        for name, wt in zip(("first", "second"), worktrees, strict=True):
            self.assertTrue(wt.is_dir())
            self.assertEqual(self.sessions.get(f"dev-{name}").status, "active")
            self.assertEqual(self.record(name).state, "local")

        # A new task with the same effective revert as main is reclaimable on the very next round.
        third = self.workspace("third", "third")
        git(third, "revert", "--no-edit", "HEAD")
        git(self.primary, "remote", "set-url", "origin", str(self.bare))
        recovered = triage.run()
        self.assertEqual([item.task for item in recovered.handled], ["hb-third（third）"])
        self.assertFalse(third.exists())
        self.assertCountEqual([ask.task for ask in recovered.decisions], ["hb-first（first）", "hb-second（second）"])
