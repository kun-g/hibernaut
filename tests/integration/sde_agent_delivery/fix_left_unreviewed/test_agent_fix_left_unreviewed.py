# Whatever ends a delivery turn, a change the passed review has not seen is reviewed before anything publishes it:
# a turn that fails after committing a fix does not fall back to the code order with it, and a person who approves
# going on past the hand-back limit sends the change to review rather than back to the same limit.
from agent_runtime.core.models import Emit, Suspend
from tests.support.pr_delivery import git
from tests.support.sde_agent_delivery import MERGE, OPEN, WAIT, AgentDeliveryCase, deliver
from tests.support.sde_delivery import PASS, dev, event

FIX = {"calc.py": "x = 2\n"}


class TestAgentFixLeftUnreviewed(AgentDeliveryCase):
    async def test_a_failed_turn_s_commit_is_reviewed_before_the_delivery_goes_on(self):
        failed = {**deliver(OPEN, WAIT, files=FIX, commit="fix after CI"), "error": "the session broke"}
        self.set_plan(sde=[dev({"calc.py": "x = 1\n"}), failed, deliver(OPEN, WAIT, MERGE)], reviewer=[PASS, PASS])
        outcome = await self.start(self.executor(delivery=self.agent_delivery()))
        assert isinstance(outcome, Emit), outcome
        text = outcome.messages[0]
        self.assertIn("Delivery: merged", text)
        self.assertIn("what it left is reviewed first", text)
        self.assertNotIn("delivered in code order", text)
        reviews = self.calls("reviewer")
        self.assertEqual(len(reviews), 2)
        self.assertIn("+x = 2", reviews[1]["prompt"].split("## Changes since the passed review")[1])
        self.assertEqual(git(self.bare, "show", "main:calc.py"), "x = 2")
        self.assertEqual(len(self.gh_calls("merge")), 1)

    async def test_an_approval_past_the_hand_back_limit_sends_the_change_to_review(self):
        self.set_plan(sde=[dev({"calc.py": "x = 1\n"}), deliver(OPEN, WAIT, files=FIX, commit="fix"),
                           deliver(OPEN, WAIT, MERGE)], reviewer=[PASS, PASS])
        executor = self.executor(delivery=self.agent_delivery(max_handbacks=0))
        pending = await self.start(executor)
        assert isinstance(pending, Suspend), pending
        self.assertIn("handed back to the developer 0 time(s) already (limit 0); a person decides now", pending.prompt)
        self.assertEqual(len(self.calls("reviewer")), 1)
        approve = event({"approval_request_id": pending.request_id, "approved": True})
        merged = await executor.execute([approve], self.resume(pending), self.caps)
        assert isinstance(merged, Emit), merged
        self.assertIn("Delivery: merged", merged.messages[0])
        self.assertEqual(len(self.calls("reviewer")), 2)
        self.assertEqual(git(self.bare, "show", "main:calc.py"), "x = 2")
