import asyncio
import sqlite3
from contextlib import closing
from dataclasses import replace

import pytest

from agent_runtime.core.models import is_session_close
from agent_runtime.engine.dispatcher import OutboxDispatcher
from tests.support.autonomous_receipt import waiting_receipt
from tests.support.fakes import RecordingChannel


def approval_ids(daemon):
    return [m.metadata["request_id"] for m in daemon.outbox.fetch_pending()
            if m.metadata.get("kind") == "approval_request"]

async def delivered_approvals(daemon):
    sink = RecordingChannel()
    dispatcher = OutboxDispatcher(outbox=daemon.outbox, channel=sink)
    await dispatcher.dispatch_once()
    await dispatcher.dispatch_once()
    return [meta["request_id"] for _, _, meta in sink.sent if meta.get("kind") == "approval_request"]


def test_recovered_approval_commits_checkpoint_and_card_together(tmp_path, monkeypatch):
    asyncio.run(check_approval(tmp_path, monkeypatch))


async def check_approval(root, monkeypatch):
    async with waiting_receipt(root, monkeypatch) as (daemon, hub, node, session, wake, worker):
        hub.register_local_node(node)
        daemon.inbox.append(wake)
        enqueue = daemon.outbox.enqueue
        with closing(sqlite3.connect(root / "hub.db")) as reader:
            def committed():
                return reader.execute(
                    "SELECT pending_request_id, (SELECT COUNT(*) FROM outbox "
                    "WHERE json_extract(metadata_json, '$.kind') = 'approval_request') "
                    "FROM sessions WHERE session_id = 's'"
                ).fetchone()

            seen_at_enqueue = []

            def observed_enqueue(inbox_id, content, metadata=None, **kwargs):
                if metadata and metadata.get("kind") == "approval_request":
                    seen_at_enqueue.append(committed())
                return enqueue(inbox_id, content, metadata, **kwargs)

            monkeypatch.setattr(daemon.outbox, "enqueue", observed_enqueue)
            await worker.process_inbox(session.inbox_id)
            assert seen_at_enqueue == [("node_receipt_first", 0)]
            assert committed() == ("req_late", 1)
        assert approval_ids(daemon) == ["req_late"]
        assert await delivered_approvals(daemon) == ["req_late"]


@pytest.mark.parametrize(("delay", "hold_close"), [(0, False), (1, False), (2, False), (1, True)])
def test_accepted_close_prevents_approval_delivery(tmp_path, monkeypatch, delay, hold_close):
    asyncio.run(check_close(tmp_path, monkeypatch, delay, hold_close))


async def check_close(root, monkeypatch, delay, hold_close):
    async with waiting_receipt(root, monkeypatch) as (daemon, hub, node, session, wake, worker):
        hub.register_local_node(node)
        daemon.inbox.append(wake)
        loop = asyncio.get_running_loop()
        recover = hub.recover_run
        accepted = []

        def request_close(turns):
            if turns:
                loop.call_soon(request_close, turns - 1)
                return
            result = daemon.mcp_server.call_tool("hibernaut_close_session", {"session_id": "s"})
            accepted.append((result["status"], daemon.sessions.get("s").pending_request_id, approval_ids(daemon)))

        async def recover_then_close(runner_id, run_id):
            result = await recover(runner_id, run_id)
            loop.call_soon(request_close, delay)
            return result

        monkeypatch.setattr(hub, "recover_run", recover_then_close)
        with monkeypatch.context() as holds:
            if hold_close:
                holds.setattr(worker, "_hold", lambda event: "waiting for slot" if is_session_close(event) else None)
            await worker.process_inbox(session.inbox_id)
            if hold_close:
                assert daemon.sessions.get("s").pending_request_id == "node_receipt_first"
                assert approval_ids(daemon) == []
                pending = daemon.inbox.fetch_pending(session.inbox_id)
                assert len(pending) == 1 and is_session_close(pending[0])

        assert accepted == [("closing", "node_receipt_first", [])]
        daemon.inbox.append(replace(wake, external_id="late", event_id="evt_late"))
        await worker.process_inbox(session.inbox_id)
        saved = daemon.sessions.get("s")
        assert (saved.status, saved.pending_request_id, saved.checkpoint) == ("closed", None, None)
        assert not daemon.inbox.fetch_pending(session.inbox_id)
        assert approval_ids(daemon) == []
        assert await delivered_approvals(daemon) == []
