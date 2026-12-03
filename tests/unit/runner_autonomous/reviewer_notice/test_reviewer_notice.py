import asyncio

from agent_runtime.adapters.autonomous_bridge import AutonomousRunnerBridge
from agent_runtime.adapters.autonomous_node import AutonomousNodeDaemon
from agent_runtime.adapters.executor_cli.reviewer_pool import SwitchNotice
from agent_runtime.adapters.storage_sqlite.db import SQLiteDatabase
from agent_runtime.adapters.storage_sqlite.stores import SQLiteOutboxAdapter
from agent_runtime.app.autonomous_node import NodeReviewNotices, _build_node_executors
from agent_runtime.app.config import parse_config
from agent_runtime.core.models import Event, SessionRef, Silent
from runner.registry import WorkspaceAffinityStore
from runner.transport.relay_client import RunnerRelayAgent
from runner.transport.relay_hub import RunnerRelayHub
from tests.support.autonomous_runner import FakeHubCaps, FakePermissions
from tests.unit.runner_autonomous.hub_config.test_hub_config import _base_hb_raw


def test_switch_reaches_original_channel_once_after_lost_ack(tmp_path):
    asyncio.run(_exercise(tmp_path))


async def _exercise(tmp_path):
    class LostAck(RunnerRelayHub):
        dropped = False

        async def _send(self, conn, payload):
            if payload["type"] == "notice.ack" and not self.dropped:
                self.dropped = True
                self._drop_connection(conn, "lost notification ack")
                return
            await super()._send(conn, payload)

    raw = _base_hb_raw()
    names = ["first-reviewer", "next-reviewer"]
    raw["executors"]["sde"].update(review=True, reviewer=names)
    raw["executors"].update({name: {"command": "/usr/bin/false"} for name in names})
    execs, db, _ = _build_node_executors(parse_config(raw), state_dir=tmp_path / "node", project_filter=(), role_filter=())
    pool = execs["demo"]["sde"]._pool
    notices = NodeReviewNotices(db)

    class Switch:
        async def execute(self, events, session, caps):
            notice = SwitchNotice(session.inbox_id, "Review", {"session_id": session.session_id,
                                  "task_context": {"title": "issue 18"}, "reply_target": "ignored"})
            pool.pick(session.session_id, round_no=1, tried={}, notice=notice)
            pool.exhausted(session.session_id, names[0], reason="quota", round_no=1)
            pool.pick(session.session_id, round_no=1, tried={names[0]: "quota"}, notice=notice)
            return Silent()

    affinity = WorkspaceAffinityStore(tmp_path / "aff.db")
    hub = LostAck(shared_token="test", affinity=affinity, heartbeat_seconds=.1)
    hub_db = SQLiteDatabase(tmp_path / "hub.db")
    outbox = SQLiteOutboxAdapter(hub_db)
    hub.notice_sink = outbox.receive_reviewer_notice
    host, port = await hub.start()
    node = AutonomousNodeDaemon(runner_id="node", max_concurrent=1, executors_by_project={"demo": {"sde": Switch()}})
    agent = RunnerRelayAgent(daemon=node, hub_url=f"ws://{host}:{port}/ws/runner", token="test", notices=notices)
    try:
        await agent.start()
        await agent.wait_connected()
        bridge = AutonomousRunnerBridge(runner=hub, executor_id="sde", project_key="demo", node_wait_seconds=0)
        event = Event(inbox_id="demo:main", source="test", external_id="1",
                      payload={"reply_channel": "lark", "reply_target": "chat18"}, correlation_key="issue18")
        await bridge.execute([event], SessionRef(session_id="s", inbox_id=event.inbox_id), FakeHubCaps(FakePermissions({})))
        async with asyncio.timeout(5):
            while not hub.dropped or agent.conn_epoch < 2 or notices.pending():
                await asyncio.sleep(.01)
        [msg] = outbox.fetch_pending()
        assert msg.inbox_id == event.inbox_id
        assert "switched to next-reviewer" in msg.content
        assert msg.metadata == {"kind": "reviewer_switch", "outcome_kind": "emit", "session_id": "s",
                                "correlation_key": "issue18", "reply_channel": "lark", "reply_target": "chat18",
                                "task_context": {"executor_id": "sde", "title": "issue 18"}}
        assert db.fetchone("SELECT status FROM outbox")[0] == "sent"
    finally:
        await agent.stop()
        await hub.stop()
        node.close()
        affinity.close()
        hub_db.close()
        db.close()
