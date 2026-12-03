import unittest
from collections.abc import Sequence
from datetime import UTC, datetime, time, timedelta, timezone

from agent_runtime.app.config import next_digest_at, parse_config
from agent_runtime.core.models import Event, SessionRef, Suspend, to_utc_iso
from agent_runtime.core.ports import RunCapabilities
from agent_runtime.engine.worker import AgentWorker
from tests.support.fakes import (
    InMemoryInbox,
    InMemoryLock,
    InMemoryMemoryStore,
    InMemoryOutbox,
    InMemoryPermission,
    InMemorySessionStore,
    InMemoryTimerStore,
)

# Always ahead of the clock: a fixed date makes the card due once the test runs after it.
MORNING = to_utc_iso(datetime.now(UTC).replace(microsecond=0) + timedelta(days=1))


class _Asking:
    def __init__(self, *, digest: bool) -> None:
        self.digest = digest

    @property
    def executor_id(self) -> str:
        return "sde"

    async def execute(self, events: Sequence[Event], session: SessionRef | None, caps: RunCapabilities) -> Suspend:
        return Suspend(request_id=f"req-{self.digest}", prompt="派活方处理不了这项审批，需要你决定。",
                       session_checkpoint="{}", digest=self.digest)


class TestApprovalDigest(unittest.IsolatedAsyncioTestCase):
    async def ask(self, *, digest: bool, next_digest: bool = True) -> InMemoryOutbox:
        inbox, outbox = InMemoryInbox(), InMemoryOutbox()
        worker = AgentWorker(worker_id="w", inbox=inbox, timers=InMemoryTimerStore(), memory=InMemoryMemoryStore(),
                             permissions=InMemoryPermission(), outbox=outbox, executor=_Asking(digest=digest),
                             lock=InMemoryLock(), sessions=InMemorySessionStore(),
                             next_digest=(lambda: MORNING) if next_digest else None)
        inbox.append(Event(inbox_id="proj:x", source="test", external_id="e1", payload={"text": "go"},
                           correlation_key="task:1"))
        await worker.process_inbox("proj:x")
        return outbox

    async def test_an_escalation_that_is_not_urgent_waits_for_the_morning_digest(self) -> None:
        outbox = await self.ask(digest=True)
        self.assertEqual(outbox.fetch_pending(), [])
        [card] = outbox.fetch_pending(now_iso=MORNING)
        self.assertEqual((card.metadata["kind"], card.metadata["digest_at"]), ("approval_request", MORNING))

    async def test_an_urgent_one_and_any_other_approval_go_out_at_once(self) -> None:
        [card] = (await self.ask(digest=False)).fetch_pending()
        self.assertNotIn("digest_at", card.metadata)
        # Without a digest time configured every approval goes out at once.
        [card] = (await self.ask(digest=True, next_digest=False)).fetch_pending()
        self.assertNotIn("digest_at", card.metadata)


class TestDigestTime(unittest.TestCase):
    def test_the_next_morning_is_today_before_it_and_tomorrow_after_it(self) -> None:
        nine = time(9, 0, tzinfo=timezone(timedelta(hours=8)))
        self.assertEqual(next_digest_at(nine, datetime(2026, 12, 2, 0, 30, tzinfo=UTC)),
                         to_utc_iso(datetime(2026, 12, 2, 1, 0, tzinfo=UTC)))
        self.assertEqual(next_digest_at(nine, datetime(2026, 12, 2, 1, 0, tzinfo=UTC)),
                         to_utc_iso(datetime(2026, 12, 3, 1, 0, tzinfo=UTC)))

    def test_the_setting_needs_a_utc_offset(self) -> None:
        config = parse_config({"runtime": {"approval_digest_at": "09:00+08:00"}})
        self.assertEqual(config.runtime.approval_digest_at, time(9, 0, tzinfo=timezone(timedelta(hours=8))))
        self.assertIsNone(parse_config({}).runtime.approval_digest_at)
        for wrong in ("09:00", "nine", 9):
            with self.subTest(wrong=wrong), self.assertRaisesRegex(ValueError, "approval_digest_at"):
                parse_config({"runtime": {"approval_digest_at": wrong}})
