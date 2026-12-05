# wait_ci never holds the worker: while CI runs it answers "waiting", the developer ends its turn and the Run suspends
# as delivery_wait; the PR's wake gives the developer a new delivery turn, which continues with wait_ci and merge.
from agent_runtime.core.models import Emit, Suspend
from tests.support.ci_failure import check
from tests.support.sde_agent_delivery import MERGE, OPEN, WAIT, AgentDeliveryCase, deliver, wake
from tests.support.sde_delivery import PASS, dev


class TestAgentDeliveryWait(AgentDeliveryCase):
    async def test_a_wait_suspends_and_the_wake_continues_the_delivery(self):
        self.set_gh(checks_sequence=[[check("pending")]])
        self.set_plan(sde=[dev({"calc.py": "x = 1\n"}), deliver(OPEN, WAIT), deliver(WAIT, MERGE)], reviewer=[PASS])
        executor = self.executor(delivery=self.agent_delivery(ci_timeout_seconds=600))
        waiting = await self.start(executor)
        assert isinstance(waiting, Suspend), waiting
        self.assertTrue(waiting.resume_after_seconds and 0 < waiting.resume_after_seconds <= 600)
        self.assertIn("waiting on", waiting.prompt)
        self.assertEqual(self.results(), ["done", "waiting"])
        self.assertEqual(self.answers()[1][1]["result"], "waiting")
        record = executor._delivery.record("task:1")
        self.assertEqual(waiting.request_id, record.wait_id)
        self.assertEqual(self.gh_calls("merge"), [])
        done = await executor.execute([wake(waiting.request_id)], self.resume(waiting), self.caps)
        assert isinstance(done, Emit), done
        self.assertIn("Delivery: merged", done.messages[0])
        self.assertEqual(self.results(), ["done", "waiting", "passed", "merged"])
        turns = self.turns()
        self.assertEqual(len(turns), 3)
        self.assertIn("## Delivery: GitHub reported on the pull request", turns[2]["prompt"])
        self.assertEqual((len(self.gh_calls("create")), len(self.gh_calls("merge"))), (1, 1))
        self.assertEqual(len(self.calls("reviewer")), 1)
