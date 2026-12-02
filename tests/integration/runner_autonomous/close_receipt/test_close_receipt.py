import asyncio
from dataclasses import replace

import pytest

from agent_runtime.adapters.autonomous_protocol import AutonomousCheckpoint
from agent_runtime.core.models import Event
from tests.support.autonomous_receipt import waiting_receipt


@pytest.mark.parametrize("close_when", ["offline", "after_timer_queued", "during_query", "while_query_blocked", "already_closed_at_reply"])
def test_close_wins_over_late_approval_receipt(tmp_path, monkeypatch, close_when):
    asyncio.run(_exercise(tmp_path, monkeypatch, close_when))


def test_plain_message_remains_pending_across_offline_receipt_wake(tmp_path, monkeypatch):
    asyncio.run(_exercise(tmp_path, monkeypatch, "plain_message"))


async def _exercise(root, monkeypatch, close_when):
    async with waiting_receipt(root, monkeypatch) as (daemon, hub, node, session, wake, worker):
        close = Event(inbox_id=session.inbox_id, session_id="s", source="session:close", external_id="close",
                      payload={"action": "close_session"})
        if close_when == "plain_message":
            message = Event(inbox_id=session.inbox_id, session_id="s", source="test", external_id="later",
                            payload={"text": "follow-up after original submission"})
            daemon.inbox.append(message)
            daemon.inbox.append(wake)
            await worker.process_inbox(session.inbox_id)
            assert [e.event_id for e in daemon.inbox.fetch_pending(session.inbox_id)] == [message.event_id]
            still_waiting = daemon.sessions.get("s")
            assert still_waiting.status == "suspended"
            pending = AutonomousCheckpoint.load(still_waiting.checkpoint)
            assert (pending.runner_id, pending.uncertain_run_id) == ("mac", "run_lost")
            assert message.event_id not in [e.event_id for e in pending.pending_events]
            return
        if close_when == "offline":
            daemon.inbox.append(close)
            await worker.process_inbox(session.inbox_id)
            assert daemon.sessions.get("s").status == "closed"
            hub.register_local_node(node)
            daemon.inbox.append(wake)
        else:
            hub.register_local_node(node)
            daemon.inbox.append(wake)
            if close_when in ("during_query", "while_query_blocked", "already_closed_at_reply"):
                recover = hub.recover_run

                async def close_before_reply(runner_id, run_id):
                    if close_when == "during_query":
                        daemon.inbox.append(close)
                    else:
                        daemon.sessions.close_session("s")
                    return await recover(runner_id, run_id)

                monkeypatch.setattr(hub, "recover_run", close_before_reply)
            else:
                daemon.inbox.append(close)
        await worker.process_inbox(session.inbox_id)
        daemon.inbox.append(replace(wake, external_id="late", event_id="evt_late"))
        await worker.process_inbox(session.inbox_id)
        saved = daemon.sessions.get("s")
        assert saved.status == "closed" and saved.pending_request_id is None and saved.checkpoint is None
        assert not daemon.inbox.fetch_pending(session.inbox_id)
        assert not [m for m in daemon.outbox.fetch_pending() if m.metadata.get("kind") == "approval_request"]
