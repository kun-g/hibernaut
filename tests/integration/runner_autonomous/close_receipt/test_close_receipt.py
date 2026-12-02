import asyncio
from dataclasses import replace

import pytest

from agent_runtime.adapters.autonomous_node import AutonomousNodeDaemon
from agent_runtime.adapters.autonomous_protocol import AutonomousCheckpoint
from agent_runtime.app.config import parse_config
from agent_runtime.app.main import build_daemon_from_config
from agent_runtime.core.models import Event, SessionRef, Suspend
from tests.support.autonomous_runner import autonomous_request
from tests.support.sde_executor import make_base_repo
from tests.unit.runner_autonomous.hub_config.test_hub_config import _base_hb_raw


@pytest.mark.parametrize("close_when", ["offline", "after_timer_queued", "during_query", "while_query_blocked", "already_closed_at_reply"])
def test_close_wins_over_late_approval_receipt(tmp_path, monkeypatch, close_when):
    asyncio.run(_exercise(tmp_path, monkeypatch, close_when))


def test_plain_message_remains_pending_across_offline_receipt_wake(tmp_path, monkeypatch):
    asyncio.run(_exercise(tmp_path, monkeypatch, "plain_message"))


async def _exercise(root, monkeypatch, close_when):
    raw = _base_hb_raw()
    raw["runtime"].update(db_path=str(root / "hub.db"), memory_root=str(root / "memory"))
    raw["projects"]["demo"].update(checkout=str(make_base_repo(root)), terminal_backend="none", worktree_backend="git")
    raw["executors"]["sde"]["interactive"] = False
    raw["runner"].update(affinity_db_path=str(root / "aff.db"), node_wait_seconds=0, listen_port=0)
    raw["runner"]["autonomous"]["include_host_node"] = False
    cfg = parse_config(raw)
    monkeypatch.setenv(cfg.runner.token_env, "q" * 36)
    daemon = build_daemon_from_config(cfg)
    hub = daemon.runner._hub

    class NeedsApproval:
        async def execute(self, *_):
            return Suspend(request_id="req_late", prompt="Approve?", session_checkpoint="inner")

    node = AutonomousNodeDaemon(runner_id="mac", max_concurrent=1, executors_by_project={"demo": {"sde": NeedsApproval()}})
    try:
        await node.run(autonomous_request("run_lost"))
        receipt = AutonomousCheckpoint(work_key="w", runner_id="mac", uncertain_run_id="run_lost", waiting_node=True)
        session = SessionRef(session_id="s", inbox_id="demo:main", executor_id="sde", status="suspended",
                             pending_request_id="node_receipt_first", checkpoint=receipt.dump(), work_key="w")
        daemon.sessions.save(session)
        wake = Event(inbox_id=session.inbox_id, session_id="s", source="timer:follow_up", external_id="wake",
                     payload={"event_type": "suspend.elapsed", "approval_request_id": session.pending_request_id})
        close = Event(inbox_id=session.inbox_id, session_id="s", source="session:close", external_id="close",
                      payload={"action": "close_session"})
        worker = daemon.pool._worker_factory(session.inbox_id, "test")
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
    finally:
        await daemon.runner.stop()
        node.close()
        daemon.close()
