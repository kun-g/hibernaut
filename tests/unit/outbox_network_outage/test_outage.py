from __future__ import annotations

import tempfile
import unittest
import urllib.error
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

from agent_runtime.adapters.storage_sqlite import SQLiteDatabase, SQLiteOutboxAdapter
from agent_runtime.engine import OutboxDispatcher


class PublishError(RuntimeError):
    pass


class DownUntil:
    # Switchboard's publisher as the Mac saw it on 2026-11-28 from 05:16 for about 40 minutes: every POST failed with
    # a TLS or DNS error, raised as the publisher's own error from the OSError underneath.
    def __init__(self, clock: Any, until: datetime) -> None:
        self.clock = clock
        self.until = until
        self.sent: list[str] = []

    async def send(self, inbox_id: str, content: str, metadata: dict[str, Any]) -> None:
        if self.clock() < self.until:
            try:
                raise urllib.error.URLError("[SSL: UNEXPECTED_EOF_WHILE_READING] EOF occurred in violation of protocol")
            except OSError as exc:
                raise PublishError(f"POST https://hub/switchboard/mcp failed: {exc!r}") from exc
        self.sent.append(content)


class Rejecting:
    # The hub answered and refused the message: no retry makes it go through.
    async def send(self, inbox_id: str, content: str, metadata: dict[str, Any]) -> None:
        raise RuntimeError("switchboard rejected execution.reported: bad report")


class Forbidden:
    # urllib raises an answered HTTP status as an OSError subclass; the hub did answer.
    async def send(self, inbox_id: str, content: str, metadata: dict[str, Any]) -> None:
        raise urllib.error.HTTPError("https://hub/webhook", 403, "Forbidden", None, None)  # type: ignore[arg-type]


class Clock:
    def __init__(self, start: datetime) -> None:
        self.now = start

    def __call__(self) -> datetime:
        return self.now


class NetworkOutageTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self) -> None:
        tmp = self.enterContext(tempfile.TemporaryDirectory())
        self.db = SQLiteDatabase(Path(tmp) / "h.db")
        self.addCleanup(self.db.close)
        self.outbox = SQLiteOutboxAdapter(self.db)
        # The message's own created_at is real time; the dispatcher's clock starts there.
        self.clock = Clock(datetime.now(UTC))

    def row(self, message_id: str) -> tuple[str, int]:
        found = self.db.fetchone("SELECT status, attempts FROM outbox WHERE message_id = ?", (message_id,))
        assert found is not None
        return str(found["status"]), int(found["attempts"])

    async def run_for(self, dispatcher: OutboxDispatcher, minutes: float, step: float = 30.0) -> None:
        end = self.clock.now + timedelta(minutes=minutes)
        while self.clock.now < end:
            await dispatcher.dispatch_once()
            self.clock.now += timedelta(seconds=step)

    async def test_a_message_outlives_a_forty_minute_network_outage(self) -> None:
        channel = DownUntil(self.clock, self.clock.now + timedelta(minutes=40))
        dispatcher = OutboxDispatcher(outbox=self.outbox, channel=channel, utc_clock=self.clock)
        msg = self.outbox.enqueue("sys:idle-work", "hb 测试提速：卡住等你")
        await self.run_for(dispatcher, 60)
        self.assertEqual(channel.sent, ["hb 测试提速：卡住等你"])
        self.assertEqual(self.row(msg.message_id)[0], "sent")

    async def test_a_network_failure_still_gives_up_after_a_day(self) -> None:
        channel = DownUntil(self.clock, self.clock.now + timedelta(days=30))
        dispatcher = OutboxDispatcher(outbox=self.outbox, channel=channel, utc_clock=self.clock)
        msg = self.outbox.enqueue("u1", "report")
        await self.run_for(dispatcher, 23 * 60, step=600)
        self.assertEqual(self.row(msg.message_id)[0], "pending")
        await self.run_for(dispatcher, 2 * 60, step=600)
        self.assertEqual(self.row(msg.message_id)[0], "failed")

    async def test_a_refusal_fails_after_the_usual_six_attempts(self) -> None:
        dispatcher = OutboxDispatcher(outbox=self.outbox, channel=Rejecting(), utc_clock=self.clock)
        msg = self.outbox.enqueue("u1", "report")
        await self.run_for(dispatcher, 15)
        self.assertEqual(self.row(msg.message_id), ("failed", 6))

    async def test_an_http_status_counts_as_an_answer(self) -> None:
        dispatcher = OutboxDispatcher(outbox=self.outbox, channel=Forbidden(), utc_clock=self.clock)
        msg = self.outbox.enqueue("u1", "report")
        await self.run_for(dispatcher, 15)
        self.assertEqual(self.row(msg.message_id), ("failed", 6))

    async def test_an_explicit_cap_still_reuses_the_last_step_for_a_refusal(self) -> None:
        dispatcher = OutboxDispatcher(outbox=self.outbox, channel=Rejecting(), utc_clock=self.clock, max_attempts=4,
                                      retry_backoff_seconds=(1.0,))
        msg = self.outbox.enqueue("u1", "report")
        await self.run_for(dispatcher, 1, step=1)
        self.assertEqual(self.row(msg.message_id), ("failed", 4))


if __name__ == "__main__":
    unittest.main()
