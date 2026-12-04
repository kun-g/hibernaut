# A later delivery on a branch whose PR is already open updates that PR and keeps its title; one whose PR a person
# closed without merging opens no other PR.
import json

from tests.support.fakes import InMemoryPermission
from tests.support.pr_delivery import DeliveryCase, git


class TestDeliveryOnAnExistingPR(DeliveryCase):
    def _next_task_on_the_branch(self, wt, title):
        (wt / "calc.py").write_text("def divide(a, b):\n    return a / b if b else 0\n")
        git(wt, "commit", "-qam", "next message")
        return self.delivery().deliver(self.request(wt, title=title), permissions=InMemoryPermission())

    def test_the_open_pr_keeps_its_title(self):
        wt = self.task("task-a", {"calc.py": "x = 1\n"})
        first = self.delivery().deliver(self.request(wt, title="divide rejects zero"), permissions=InMemoryPermission())
        second = self._next_task_on_the_branch(wt, "接续原群指派：先核对原 PR，再完成原范围内的调整")
        self.assertEqual((second.problem, second.state, second.pr_number), ("", "pr_open", first.pr_number))
        [pr] = self.gh_state()["prs"]
        self.assertEqual((pr["title"], pr["edits"]), ("divide rejects zero", 1))
        self.assertIn("next message", git(self.bare, "log", "--format=%s", "hb/task-a"))
        self.assertEqual(len(self.gh_calls("create")), 1)

    def test_a_pr_found_on_the_branch_is_named_in_the_history(self):
        wt = self.task("task-a", {"calc.py": "x = 1\n"})
        self.delivery().deliver(self.request(wt), permissions=InMemoryPermission())
        rec = self.delivery().deliver(self.request(wt, work_key="task:moved"), permissions=InMemoryPermission())
        self.assertEqual((rec.pr_number, rec.history), (1, ["PR #1 updated"]))

    def test_a_closed_pr_is_not_replaced_by_a_new_one(self):
        wt = self.task("task-a", {"calc.py": "x = 1\n"})
        first = self.delivery().deliver(self.request(wt), permissions=InMemoryPermission())
        state = self.gh_state()
        state["prs"][0]["state"] = "CLOSED"
        self.state_file.write_text(json.dumps(state))
        second = self._next_task_on_the_branch(wt, "and the second screen")
        self.assertIn(f"PR #{first.pr_number} of hb/task-a was closed without merging", second.problem)
        self.assertEqual(len(self.gh_state()["prs"]), 1)
        self.assertEqual(len(self.gh_calls("create")), 1)

    def test_another_pr_on_the_branch_does_not_stand_in_for_a_closed_one(self):
        wt = self.task("task-a", {"calc.py": "x = 1\n"})
        self.delivery().deliver(self.request(wt), permissions=InMemoryPermission())
        state = self.gh_state()
        state["prs"][0]["state"] = "CLOSED"
        state["prs"].append({**state["prs"][0], "number": 2, "url": "https://github.example/o/r/pull/2",
                             "state": "OPEN", "title": "someone else's", "body": "theirs"})
        self.state_file.write_text(json.dumps(state))
        second = self._next_task_on_the_branch(wt, "and the second screen")
        self.assertIn("PR #1 of hb/task-a was closed without merging", second.problem)
        self.assertEqual(self.gh_state()["prs"][1]["body"], "theirs")
        # Nothing was pushed: the branch, which #2 shows too, stays where the first delivery left it.
        self.assertNotIn("next message", git(self.bare, "log", "--format=%s", "hb/task-a"))
