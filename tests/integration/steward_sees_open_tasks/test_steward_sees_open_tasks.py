# The deployment hands the project Steward its open tasks: what it forwarded earlier is listed in its next prompt.
import asyncio
import json
import os
from pathlib import Path
from typing import Any
from unittest.mock import patch

from tests.support.coder_reviewer import git
from tests.support.sde_executor import make_base_repo
from tests.support.steward import MAIN, SDE, DaemonCase
from tests.support.visible_roles import FakeOrcaTerminals


class StewardSeesOpenTasks(DaemonCase):
    def setUp(self) -> None:
        super().setUp()
        git(self.root, "clone", "-q", str(make_base_repo(self.root)), str(self.repo))
        git(self.repo, "config", "user.email", "t@example.invalid")
        git(self.repo, "config", "user.name", "t")
        self.log = self.root / "calls.jsonl"
        plan = self.root / "plan.json"
        plan.write_text(json.dumps({
            "steward": [
                {"calls": [{"tool": "forward_to_inbox", "arguments": {
                    "target_inbox": SDE, "text": "Divide must reject zero. Raise ValueError.", "title": "Zero divisor",
                }}]},
                {"output": {"action": "reply", "message": "noted"}},
            ],
            "sde": [{"write": {"calc.py": "def divide(a, b):\n    return a / b\n"}}],
        }))
        self.enterContext(patch.dict(os.environ, {"FAKE_CLAUDE_LOG": str(self.log), "FAKE_PLAN": str(plan)}))
        self.orca = FakeOrcaTerminals(self.root)
        self.enterContext(patch("agent_runtime.adapters.executor_cli.orca._orca", new=self.orca))

    async def asyncTearDown(self) -> None:
        await self.orca.close_all()

    def launches(self) -> list[dict[str, Any]]:
        calls = [json.loads(line) for line in Path(self.log).read_text().splitlines()]
        return [c for c in calls if "answers" not in c and c["role"] != "probe"]

    async def test_the_next_turn_lists_the_task_it_started(self) -> None:
        daemon = await self.run_daemon((MAIN, "feishu:1", {"text": "divide is broken"}))
        daemon.handler.ingest(inbox_id=MAIN, source="switchboard:feishu", external_id="later",
                              payload={"text": "what about the docs?"}, correlation_key="feishu:2")
        stop = asyncio.Event()
        pool = asyncio.create_task(daemon.pool.run_forever(stop))
        await daemon.pool.wait_until_idle(60)
        stop.set()
        await pool
        self.assertEqual([c["role"] for c in self.launches()], ["steward", "sde", "steward"])
        steward = [c for c in self.launches() if c["role"] == "steward"]
        self.assertIn("## Open tasks\n", steward[0]["prompt"])
        self.assertIn("(none)", steward[0]["prompt"])
        self.assertIn(f"`{SDE}`", steward[-1]["prompt"])
        self.assertIn("Zero divisor — Divide must reject zero", steward[-1]["prompt"])
