import asyncio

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

    def __init__(self, report):
        self.report = report

    async def look_around(self, event, caps):
        return self.report

    async def execute(self, events, session, caps):
        raise AssertionError("a look-around never runs the ordinary executor")


def look_around(report):
    inbox, outbox = InMemoryInbox(), InMemoryOutbox()
    worker = AgentWorker(worker_id="w", inbox=inbox, timers=InMemoryTimerStore(), memory=InMemoryMemoryStore(),
                         permissions=InMemoryPermission(), outbox=outbox, lock=InMemoryLock(),
                         sessions=InMemorySessionStore(), executor=Inspector(report))
    inbox.append(Event("user:main", "timer:look-around", "config:look-around:2026-12-03T00:30:00+00:00",
                       {"timer_id": "config:look-around"}))
    asyncio.run(worker.process_inbox("user:main"))
    return outbox.fetch_pending()


def test_the_morning_report_goes_out_as_the_look_around_result_for_the_approver():
    [message] = look_around("巡视报告 2026-12-03：没有要你定的事。")
    assert message.inbox_id == "user:main"
    assert message.content == "巡视报告 2026-12-03：没有要你定的事。"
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


def test_a_look_around_without_a_report_says_nothing():
    assert look_around(None) == []
