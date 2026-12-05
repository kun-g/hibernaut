# Whatever ends a delivery turn, a change the passed review has not seen is reviewed before anything publishes it:
# a turn that fails after committing a fix does not fall back to the code order with it, and a person who approves
# going on past the hand-back limit sends the change to review rather than back to the same limit (a dispatcher's
# retry does not), and a change after the merge is named in the receipt instead of passing as delivered.
from agent_runtime.core.models import ADVICE_SOURCE, Emit, Event, Suspend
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

    async def test_a_dispatcher_retry_does_not_lift_the_hand_back_limit(self):
        self.set_plan(sde=[dev({"calc.py": "x = 1\n"}), deliver(OPEN, WAIT, files=FIX, commit="fix")],
                      reviewer=[PASS, PASS])
        executor = self.executor(delivery=self.agent_delivery(max_handbacks=0))
        pending = await self.start(executor)
        assert isinstance(pending, Suspend), pending
        advice = Event(inbox_id="proj:x", source=ADVICE_SOURCE, external_id="advice-1", correlation_key="task:1",
                       payload={"approval_request_id": pending.request_id, "action": "retry", "comment": "go on"})
        again = await executor.execute([advice], self.resume(pending), self.caps)
        assert isinstance(again, Suspend), again
        self.assertIn("(limit 0); a person decides now", again.prompt)
        self.assertEqual(len(self.calls("reviewer")), 1)
        self.assertEqual(self.gh_calls("merge"), [])

    async def test_a_change_after_the_merge_is_named_not_delivered(self):
        for review in (True, False):
            with self.subTest(review=review):
                self.setUp()
                self.set_plan(sde=[dev({"calc.py": "x = 1\n"}), deliver(OPEN, WAIT, MERGE, files=FIX, commit="late")],
                              reviewer=[PASS])
                delivery = self.agent_delivery(**({} if review else {"require_review": False}))
                outcome = await self.start(self.executor(review=review, delivery=delivery))
                assert isinstance(outcome, Emit), outcome
                text = outcome.messages[0]
                self.assertIn("Delivery: merged", text)
                self.assertIn("Not delivered: the developer changed the branch after PR #1 merged (HEAD ", text)
                self.assertEqual(git(self.bare, "show", "main:calc.py"), "x = 1")
                self.assertEqual(len(self.calls("reviewer")), int(review))
