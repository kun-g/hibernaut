# A delivery turn in which the developer calls no tool (a session started before its project switched on has none)
# does not strand the task: Hibernaut delivers in the code order from the record, and the history says so.
from agent_runtime.core.models import Emit
from tests.support.sde_agent_delivery import AgentDeliveryCase, deliver
from tests.support.sde_delivery import PASS, dev


class TestAgentNoDeliveryCall(AgentDeliveryCase):
    async def test_no_call_falls_back_to_the_code_order(self):
        self.set_plan(sde=[dev({"calc.py": "x = 1\n"}), deliver()], reviewer=[PASS])
        outcome = await self.start(self.executor(delivery=self.agent_delivery()))
        assert isinstance(outcome, Emit), outcome
        text = outcome.messages[0]
        self.assertIn("Delivery: merged", text)
        self.assertIn("History: delivery turn: no delivery call", text)
        self.assertIn("History: the developer made no delivery call; delivered in code order", text)
        self.assertEqual(len(self.turns()), 2)
        self.assertEqual(len(self.gh_calls("merge")), 1)


class TestDriverCodeIsUnchanged(AgentDeliveryCase):
    async def test_by_default_the_session_has_no_delivery_tools_and_the_code_delivers(self):
        for driver in ({}, {"driver": "code"}):
            with self.subTest(driver=driver):
                self.setUp()
                self.set_plan(sde=[dev({"calc.py": "x = 1\n"})], reviewer=[PASS])
                outcome = await self.start(self.executor(delivery=self.delivery(auto_merge=True, **driver)))
                assert isinstance(outcome, Emit), outcome
                self.assertIn("Delivery: merged", outcome.messages[0])
                [turn] = self.turns()
                self.assertNotIn("hibernaut_delivery", " ".join(turn["argv"]))
                self.assertIn("do not push, open a pull request or merge", turn["prompt"])
                self.assertIn("do not bump, push, open or merge a PR yourself", " ".join(turn["argv"]))
