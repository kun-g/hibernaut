import asyncio

import pytest

from agent_runtime.adapters.channels.switchboard_bridge import SwitchboardChannelAdapter
from agent_runtime.core.models import NOTIFY_APPROVER_KEY, Event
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


class Inspector:
    executor_id = "chief"

    def __init__(self, report, outbox):
        self.report = report
        self.outbox = outbox
        # What the Outbox held each time the report was confirmed as delivered.
        self.delivered: list[list[str]] = []

    async def look_around(self, event, caps):
        return self.report

    def report_delivered(self, event):
        self.delivered.append([m.content for m in self.outbox.fetch_pending()])

    async def execute(self, events, session, caps):
        raise AssertionError("a look-around never runs the ordinary executor")


class BrokenOutbox(InMemoryOutbox):
    def enqueue(self, inbox_id, content, metadata=None):
        raise RuntimeError("disk full")


def run(inspector, outbox):
    inbox = InMemoryInbox()
    worker = AgentWorker(worker_id="w", inbox=inbox, timers=InMemoryTimerStore(), memory=InMemoryMemoryStore(),
                         permissions=InMemoryPermission(), outbox=outbox, lock=InMemoryLock(),
                         sessions=InMemorySessionStore(), executor=inspector)
    inbox.append(Event("user:main", "timer:look-around", "config:look-around:2026-12-03T00:30:00+00:00",
                       {"timer_id": "config:look-around"}))
    asyncio.run(worker.process_inbox("user:main"))


def look_around(report):
    outbox = InMemoryOutbox()
    inspector = Inspector(report, outbox)
    run(inspector, outbox)
    return outbox, inspector


def test_the_morning_report_goes_out_as_the_look_around_result_for_the_approver():
    outbox, inspector = look_around("巡视报告 2026-12-03：没有要你定的事。")
    [message] = outbox.fetch_pending()
    assert message.inbox_id == "user:main"
    assert message.content == "巡视报告 2026-12-03：没有要你定的事。"
    # Confirmed only once the Outbox has it.
    assert inspector.delivered == [["巡视报告 2026-12-03：没有要你定的事。"]]
    meta = message.metadata
    assert meta[NOTIFY_APPROVER_KEY] is True
    assert meta["correlation_key"].startswith("look-around:")
    assert meta["outcome_kind"] == "emit"
    # Switchboard is told to send it where approval cards go: it answers no conversation of its own.
    published = []
    channel = SwitchboardChannelAdapter(published.append)
    report = channel.build_report("user:main", message.content, meta)
    assert report is not None
    assert report.metadata[NOTIFY_APPROVER_KEY] is True
    assert report.body == message.content


def test_a_report_the_outbox_did_not_take_is_not_confirmed():
    outbox = BrokenOutbox()
    inspector = Inspector("巡视报告 2026-12-03：没有要你定的事。", outbox)
    with pytest.raises(RuntimeError, match="disk full"):
        run(inspector, outbox)
    assert inspector.delivered == []


def test_a_look_around_without_a_report_says_nothing():
    outbox, inspector = look_around(None)
    assert outbox.fetch_pending() == []
    assert inspector.delivered == []
