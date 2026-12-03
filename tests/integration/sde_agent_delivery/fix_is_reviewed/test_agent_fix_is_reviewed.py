# A CI failure is the developer's to fix in its delivery turn. The tools refuse to publish the fix before the review
# has seen it; the review sees only the fix, and the next delivery turn merges.
from agent_runtime.core.models import Emit
from tests.support.ci_failure import check
from tests.support.pr_delivery import git
from tests.support.sde_agent_delivery import MERGE, OPEN, WAIT, AgentDeliveryCase, deliver
from tests.support.sde_delivery import PASS, dev


class TestAgentFixIsReviewed(AgentDeliveryCase):
    async def test_a_ci_fix_is_reviewed_before_the_tools_publish_it(self):
        self.set_gh(checks_sequence=[[check("fail", link="")]])
        self.set_plan(sde=[dev({"calc.py": "x = 1\n"}),
                           deliver(OPEN, WAIT, after=(OPEN, MERGE), files={"calc.py": "x = 2\n"}, commit="fix CI"),
                           deliver(OPEN, WAIT, MERGE)],
                      reviewer=[PASS, PASS])
        outcome = await self.start(self.executor(delivery=self.agent_delivery()))
        assert isinstance(outcome, Emit), outcome
        text = outcome.messages[0]
        self.assertIn("Delivery: merged", text)
        self.assertIn("Delivery hand-back 1 of 2: CI failed on", text)
        self.assertIn("fixed by the developer in its delivery turn", text)
        self.assertEqual(self.results(), ["done", "problem", "refused", "refused", "done", "passed", "merged"])
        failed = self.answers()[1][1]
        self.assertEqual((failed["handback"]["kind"], failed["handback"]["checks"][0]["name"]), ("ci", "gates"))
        for refused in (self.answers()[2][1], self.answers()[3][1]):
            self.assertIn("refused: the branch has changes since the passed review (calc.py", refused)
        reviews = self.calls("reviewer")
        self.assertEqual(len(reviews), 2)
        self.assertIn("## Why this is reviewed again", reviews[1]["prompt"])
        self.assertIn("+x = 2", reviews[1]["prompt"].split("## Changes since the passed review")[1])
        self.assertEqual(git(self.bare, "show", "main:calc.py"), "x = 2")
        self.assertEqual(len(self.gh_calls("merge")), 1)
