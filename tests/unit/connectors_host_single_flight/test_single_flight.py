# One HostBroker runs at most one upstream search at a time: a second call that arrives while the first is anywhere
# inside the critical section (cooldown read, upstream call, cooldown write) is refused and never reaches upstream.
import asyncio
import json
import tempfile
from pathlib import Path

import pytest

from connectors.guard import Allowlist
from connectors.host import HostBroker

REQUEST = json.dumps({"grant": "profile-grant", "service": "scys", "tool": "contentSearch",
                      "arguments": {"keyword": "k"}}).encode()


class SlowUpstream:
    def __init__(self, reply):
        self.reply = reply
        self.entered = asyncio.Event()
        self.release = asyncio.Event()
        self.calls = 0
        self.active = 0
        self.peak = 0

    async def call(self, server, tool, arguments):
        self.calls += 1
        self.active += 1
        self.peak = max(self.peak, self.active)
        self.entered.set()
        try:
            await self.release.wait()
            return self.reply
        finally:
            self.active -= 1

    async def close(self):
        pass


@pytest.fixture
def profile():
    with tempfile.TemporaryDirectory(prefix="cx-", dir="/tmp") as tmp:
        path = Path(tmp)
        (path / "grant").write_text("profile-grant")
        (path / "grant").chmod(0o600)
        yield path


@pytest.mark.parametrize("reply", [
    {"content": [{"type": "text", "text": "one result"}]},
    {"isError": True, "content": [{"type": "text", "text": json.dumps({"code": "MCP_RATE_LIMITED", "retryAfterSeconds": 30})}]},
])
def test_second_call_is_refused_while_the_first_is_in_flight(profile, reply):
    receipts = []

    async def run():
        upstream = SlowUpstream(reply)
        broker = HostBroker(profile, {"scys": upstream}, Allowlist(frozenset({"scys.contentSearch"})),
                            audit=receipts.append)
        first = asyncio.create_task(broker.answer(REQUEST))
        await upstream.entered.wait()
        # Every await point of the first call has yielded at least once by now; more arrivals still find it busy.
        # A broker without the lock would park them in the upstream instead: the timeout turns that into a failure.
        async with asyncio.timeout(5):
            others = [await broker.answer(REQUEST) for _ in range(3)]
        upstream.release.set()
        return await first, others, upstream

    first, others, upstream = asyncio.run(run())
    assert all(o == {"isError": True, "content": [{"type": "text", "text": "Another host call is in progress"}]}
               for o in others)
    assert upstream.calls == 1 and upstream.peak == 1
    if "isError" in reply:
        assert json.loads(first["content"][0]["text"]) == {"code": "MCP_RATE_LIMITED", "retryAfterSeconds": 30}
        assert float((profile / "retry-at").read_text()) > 0
    else:
        assert first == {"content": [{"type": "text", "text": "one result"}]}
    assert [r["reason"] for r in receipts[:3]] == ["busy", "busy", "busy"]
    assert receipts[3]["outcome"] == ("ok" if "isError" not in reply else "rate_limited")


def test_calls_scheduled_together_on_an_idle_broker_are_refused_while_busy(profile, monkeypatch):
    # Queue all calls on the same loop. The first holds the lock when the upstream yields.
    upstream = SlowUpstream({"content": [{"type": "text", "text": "r"}]})
    upstream.release.set()
    broker = HostBroker(profile, {"scys": upstream}, Allowlist(frozenset({"scys.contentSearch"})), audit=lambda r: None)
    original = broker.clients["scys"].call

    async def yielding_call(*args):
        await asyncio.sleep(0)
        await asyncio.sleep(0)
        return await original(*args)

    monkeypatch.setattr(upstream, "call", yielding_call)

    async def run():
        async with asyncio.timeout(5):
            return await asyncio.gather(*(broker.answer(REQUEST) for _ in range(5)))

    replies = asyncio.run(run())
    assert sum("content" in r and not r.get("isError") for r in replies) == 1
    busy = {"isError": True, "content": [{"type": "text", "text": "Another host call is in progress"}]}
    assert replies.count(busy) == 4
    assert upstream.calls == 1 and upstream.peak == 1
