# The delivery tools refuse what their gates forbid, whoever calls them: merging needs a passed review, CI passed on
# the PR head and the permission table's tier; a tier that asks a person suspends the task until the approval.
from agent_runtime.adapters.delivery import MERGE_TOOL
from agent_runtime.core.models import Emit, PermissionDecision, Suspend
from tests.support.fakes import InMemoryPermission
from tests.support.sde_agent_delivery import MERGE, OPEN, WAIT, AgentDeliveryCase, deliver
from tests.support.sde_delivery import PASS, dev, event


class TestAgentDeliveryGates(AgentDeliveryCase):
    async def test_without_a_passed_review_wait_ci_and_merge_are_held(self):
        self.set_plan(sde=[dev({"calc.py": "x = 1\n"}), deliver(OPEN, WAIT, MERGE)])
        outcome = await self.start(self.executor(review=False, delivery=self.agent_delivery()))
        assert isinstance(outcome, Emit), outcome
        self.assertEqual(self.results(), ["done", "held", "held"])
        for _, answer in self.answers()[1:]:
            self.assertIn("review: merging needs a passing independent review (review=off)", answer["held_by"])
        self.assertIn("Delivery: pr_open - PR created", outcome.messages[0])
        self.assertEqual(self.gh_calls("merge"), [])

    async def test_merge_before_ci_passed_on_the_head_is_held_and_the_code_order_finishes(self):
        self.set_plan(sde=[dev({"calc.py": "x = 1\n"}), deliver(OPEN, MERGE)], reviewer=[PASS])
        outcome = await self.start(self.executor(delivery=self.agent_delivery()))
        assert isinstance(outcome, Emit), outcome
        self.assertEqual(self.results(), ["done", "held"])
        self.assertIn("ci: merging needs CI passed on the PR head", self.answers()[1][1]["held_by"])
        # The tool held; the turn ended short of the merge, so the code order waited for CI and merged.
        text = outcome.messages[0]
        self.assertIn("History: the developer ended the delivery turn before the merge; continued in code order", text)
        self.assertIn("Delivery: merged", text)
        self.assertEqual(len(self.gh_calls("merge")), 1)

    async def test_a_person_tier_suspends_and_the_approval_lets_the_next_turn_merge(self):
        self.caps.permissions = InMemoryPermission({MERGE_TOOL: PermissionDecision("defer", "merging needs a person")})
        self.set_plan(sde=[dev({"calc.py": "x = 1\n"}), deliver(OPEN, WAIT), deliver(WAIT, MERGE)], reviewer=[PASS])
        executor = self.executor(delivery=self.agent_delivery())
        outcome = await self.start(executor)
        assert isinstance(outcome, Suspend), outcome
        self.assertIn("delivery.merge needs approval: merging needs a person", outcome.prompt)
        self.assertEqual(self.results(), ["done", "held"])
        self.assertIn("delivery.merge waits for a decision (person)", self.answers()[1][1]["approval"])
        self.assertEqual(self.gh_calls("merge"), [])
        approve = event({"approval_request_id": outcome.request_id, "approved": True})
        merged = await executor.execute([approve], self.resume(outcome), self.caps)
        assert isinstance(merged, Emit), merged
        self.assertIn("Delivery: merged", merged.messages[0])
        self.assertEqual(self.results(), ["done", "held", "passed", "merged"])
        self.assertIn("## Delivery: approved (delivery.merge)", self.turns()[2]["prompt"])

    async def test_a_blocked_merge_is_never_made(self):
        self.caps.permissions = InMemoryPermission({MERGE_TOOL: PermissionDecision("block", "no merging here")})
        self.set_plan(sde=[dev({"calc.py": "x = 1\n"}), deliver(OPEN, WAIT, MERGE)], reviewer=[PASS])
        outcome = await self.start(self.executor(delivery=self.agent_delivery()))
        assert isinstance(outcome, Emit), outcome
        self.assertEqual(self.results(), ["done", "held", "held"])
        self.assertIn("Note: delivery.merge blocked: no merging here", outcome.messages[0])
        self.assertEqual(self.gh_calls("merge"), [])
