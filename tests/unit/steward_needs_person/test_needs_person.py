from __future__ import annotations

import tempfile
import unittest
from datetime import datetime
from pathlib import Path
from typing import Any
from unittest.mock import patch

from agent_runtime.adapters.channels.file_outbox import outbox_context, render_header
from agent_runtime.adapters.channels.switchboard_bridge import notification_kind
from agent_runtime.adapters.executor_cli.steward import StewardExecutor
from agent_runtime.adapters.storage_sqlite import SQLiteDatabase, SQLiteOutboxAdapter
from agent_runtime.adapters.storage_sqlite.ops_status import SQLiteOpsStatus
from agent_runtime.core.models import TASK_CONTEXT_KEY
from ledger.schema_validate import validate_run_record_dict
from tests.support.steward import MAIN, DaemonCase

ASKED = "仓库还没装 lambdatheory-agent；装好后重新发起接入。"


class NeedsPersonTests(DaemonCase):
    # 12-03/12-04: the system Steward stopped short of onboarding until a person installed the GitHub App and bound
    # the group, and said so; the Run ended "failed" and counted with the real failures.
    def setUp(self) -> None:
        super().setUp()
        self.repo.mkdir()

        async def steward(executor: Any, native: Any, prompt: Any, caps: Any, tools: Any) -> dict[str, Any]:
            return {"session_id": "test-steward",
                    "structured_output": {"action": "reply", "message": ASKED, "status": "needs_person"}}

        self.enterContext(patch.object(StewardExecutor, "_converse", new=steward))

    async def answer(self) -> Any:
        daemon = await self.run_daemon((MAIN, "feishu:1", {"text": "接入项目", "reply_channel": "feishu"}))
        [message] = [m for m in daemon.outbox.fetch_pending(limit=50) if m.metadata["kind"] == "emit"]
        return message

    async def test_the_run_ends_needing_a_person_and_the_outbox_says_so(self) -> None:
        message = await self.answer()

        self.assertEqual(message.content, ASKED)
        self.assertEqual(message.metadata[TASK_CONTEXT_KEY]["status"], "needs_person")
        header = render_header(outbox_context(MAIN, message.metadata), stamp=datetime(2026, 12, 5),
                               events_url="http://127.0.0.1:8080/events")
        self.assertIn("- 状态：需要人", header)
        self.assertNotIn("失败", header)

    async def test_it_still_reaches_the_person_as_a_blocker(self) -> None:
        message = await self.answer()

        self.assertEqual(notification_kind(message.metadata), ("run_completed", True))

    def test_the_run_ledger_takes_it(self) -> None:
        self.assertNotIn("emit_status", " ".join(validate_run_record_dict(_ledger_row("needs_person"))))
        self.assertIn("emit_status", " ".join(validate_run_record_dict(_ledger_row("nonsense"))))


def _ledger_row(status: str) -> dict[str, Any]:
    return {"emit_status": status}


class RuntimeStatusTests(unittest.TestCase):
    # runtime_status, what a Steward reads to say how hb has been running, lists them apart from the failures.
    def test_needing_a_person_is_listed_apart_from_failures(self) -> None:
        root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        db = SQLiteDatabase(str(root / "x.db"))
        self.addCleanup(db.close)
        outbox = SQLiteOutboxAdapter(db)
        for title, status in (("接入能源工厂", "needs_person"), ("修除法", "failed")):
            outbox.enqueue("sys:ops", ASKED, {"kind": "emit", TASK_CONTEXT_KEY: {
                "title": title, "status": status, "executor_id": "hibernaut-ops"}})
        reader = SQLiteOpsStatus(db, timers=lambda: (), sde_agents=lambda: frozenset(), delivers=lambda inbox: False)

        report = reader.report(hours=24, timer_runs=0)

        self.assertEqual([i["what"] for i in report["needs_person"]["items"]], ["接入能源工厂"])
        self.assertEqual([i["what"] for i in report["failed"]["items"]], ["修除法"])
