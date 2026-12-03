# Driver "agent": after the review passes, the developer session gets a delivery turn and calls open_pr, wait_ci and
# merge itself; the tools' gates hold, and the task ends merged as with the code order.
from agent_runtime.core.models import Emit
from tests.support.pr_delivery import git
from tests.support.sde_agent_delivery import MERGE, OPEN, WAIT, AgentDeliveryCase, deliver
from tests.support.sde_delivery import PASS, dev


class TestAgentDelivers(AgentDeliveryCase):
    async def test_the_developer_opens_the_pr_waits_for_ci_and_merges(self):
        self.set_plan(sde=[dev({"calc.py": "x = 1\n"}), deliver(OPEN, WAIT, MERGE)], reviewer=[PASS])
        outcome = await self.start(self.executor(delivery=self.agent_delivery()))
        assert isinstance(outcome, Emit), outcome
        text = outcome.messages[0]
        self.assertIn("Delivery: merged", text)
        self.assertIn("History: delivery turn: open_pr: done, wait_ci: passed, merge: merged", text)
        self.assertEqual(self.results(), ["done", "passed", "merged"])
        first, turn = self.turns()
        # Every turn of the session has the tools; only the delivery turn's calls are answered.
        self.assertIn("mcp__hibernaut_delivery__merge", first["argv"][first["argv"].index("--allowedTools") + 1])
        self.assertIn("hibernaut_delivery tools", first["prompt"])
        self.assertIn("# Delivering with the tools", " ".join(first["argv"]))
        self.assertIn("## Delivery turn\nThe independent review passed", turn["prompt"])
        self.assertIn("--resume", turn["argv"])
        [merge] = self.gh_calls("merge")
        head = self.gh_state()["prs"][0]["merged_head"]
        self.assertEqual(merge[merge.index("--match-head-commit") + 1], head)
        self.assertEqual(git(self.bare, "show", "main:calc.py"), "x = 1")
        self.assertIn('"0.5.0"', self.main_file())
        self.assertEqual(len(self.calls("reviewer")), 1)
