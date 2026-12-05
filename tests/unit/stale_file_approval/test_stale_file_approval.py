from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

from agent_runtime.adapters.channels.file_outbox import OutboxContext, approval_event
from agent_runtime.app.bootstrap import build_runtime
from agent_runtime.core.models import Emit, Suspend
from tests.support.fakes import RecordingChannel


class StaleFileApprovalTests(unittest.IsolatedAsyncioTestCase):
    # 2026-12-01: a reject posted from an Outbox file after the session had closed started a new, empty development
    # round on the inbox's default executor, and that round failed for want of a task.
    def setUp(self) -> None:
        tmp = tempfile.TemporaryDirectory(prefix="stale_file_approval_")
        self.addCleanup(tmp.cleanup)
        root = Path(tmp.name)
        self.app = build_runtime(db_path=root / "runtime.db", memory_dir=root / "memory", channel=RecordingChannel())
        self.addCleanup(self.app.close)

    async def suspend(self) -> str:
        self.app.handler.ingest(inbox_id="u1", source="im", external_id="task",
                                payload={"action": "send_email", "to": "a@example.invalid"})
        (run,) = await self.app.worker.process_inbox("u1")
        assert isinstance(run.outcome, Suspend)
        return run.outcome.request_id

    def post_from_outbox_file(self, request_id: str, *, approved: bool) -> str:
        ctx = OutboxContext(title="t", source="im", inbox_id="u1", correlation_key="", session_id="",
                            executor_id="", status="", approval_request_id=request_id)
        body = approval_event(ctx, approved=approved)
        result = self.app.handler.ingest(inbox_id=body["inbox_id"], source=body["source"],
                                         external_id=body["external_id"], payload=body["payload"])
        return result.event_id

    def event_row(self, event_id: str) -> tuple[str, str | None, str | None]:
        row = self.app.db.fetchone("SELECT status, last_error, session_id FROM event_inbox WHERE event_id = ?",
                                   (event_id,))
        assert row is not None
        return row[0], row[1], row[2]

    async def test_a_decision_for_a_request_no_longer_open_runs_nothing(self) -> None:
        request_id = await self.suspend()
        self.post_from_outbox_file(request_id, approved=True)
        (resumed,) = await self.app.worker.process_inbox("u1")
        self.assertIsInstance(resumed.outcome, Emit)
        sessions = self.app.db.fetchone("SELECT count(*) FROM sessions")

        late = self.post_from_outbox_file(request_id, approved=False)

        self.assertEqual(await self.app.worker.process_inbox("u1"), [])
        status, error, _ = self.event_row(late)
        self.assertEqual(status, "failed")
        self.assertIn("does not match a pending request", error or "")
        self.assertEqual(self.app.db.fetchone("SELECT count(*) FROM sessions"), sessions)

    async def test_a_decision_for_the_open_request_still_resumes_it(self) -> None:
        request_id = await self.suspend()
        decision = self.post_from_outbox_file(request_id, approved=False)

        (run,) = await self.app.worker.process_inbox("u1")

        self.assertIsInstance(run.outcome, Emit)
        self.assertEqual(self.event_row(decision)[0], "done")
