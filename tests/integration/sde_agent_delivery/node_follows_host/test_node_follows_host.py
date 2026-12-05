# A runner node whose own table delivers in code order and never merges, given the control host's settings for the
# project (driver "agent", auto_merge): its developer session calls open_pr, wait_ci and merge itself, through this
# node's gh, and the task ends merged.
import dataclasses
import os
from types import SimpleNamespace
from unittest.mock import patch

from agent_runtime.adapters.delivery import delivery_settings
from agent_runtime.app.autonomous_node import host_delivery
from agent_runtime.core.models import Emit
from tests.support.pr_delivery import git
from tests.support.sde_agent_delivery import MERGE, OPEN, WAIT, AgentDeliveryCase, deliver
from tests.support.sde_delivery import PASS, dev


class TestNodeFollowsHost(AgentDeliveryCase):
    async def test_the_hosts_agent_driver_reaches_the_node(self):
        self.enterContext(patch.dict(os.environ, {"FAKE_GH_STATE": str(self.state_file)}))
        self.set_plan(sde=[dev({"calc.py": "x = 1\n"}), deliver(OPEN, WAIT, MERGE)], reviewer=[PASS])
        node_own = self.config  # what the nodes had: no driver, no auto_merge
        host = dataclasses.replace(self.config, driver="agent", auto_merge=True, gh_command="/host/gh")
        adopt = host_delivery({"x": SimpleNamespace(delivery=node_own)}, self.db)
        executor = adopt("x", self.executor(delivery=self.delivery()), delivery_settings(host))
        outcome = await self.start(executor)
        assert isinstance(outcome, Emit), outcome
        text = outcome.messages[0]
        print(text)
        self.assertIn("Delivery: merged", text)
        self.assertIn("History: delivery turn: open_pr: done, wait_ci: passed, merge: merged", text)
        self.assertEqual(self.results(), ["done", "passed", "merged"])
        first, _ = self.turns()
        self.assertIn("mcp__hibernaut_delivery__merge", first["argv"][first["argv"].index("--allowedTools") + 1])
        self.assertEqual(len(self.gh_calls("merge")), 1)
        self.assertEqual(git(self.bare, "show", "main:calc.py"), "x = 1")
