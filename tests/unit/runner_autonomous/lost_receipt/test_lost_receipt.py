import asyncio
from dataclasses import replace

import pytest

from agent_runtime.adapters.autonomous_bridge import AutonomousRunnerBridge
from agent_runtime.adapters.autonomous_node import AutonomousNodeDaemon
from agent_runtime.adapters.autonomous_protocol import AutonomousCheckpoint
from agent_runtime.core.models import Emit, Event, SessionRef, Suspend
from runner.registry import WorkspaceAffinityStore
from runner.transport.relay_client import RunnerRelayAgent
from runner.transport.relay_hub import RunnerRelayHub
from tests.support.autonomous_runner import FakeHubCaps, FakePermissions


@pytest.mark.parametrize("interrupted", [False, True])
def test_lost_terminal_receipt_survives_node_restart(tmp_path, interrupted):
    asyncio.run(_exercise(tmp_path, interrupted))


async def _exercise(tmp_path, interrupted):
    class DropReceipt(RunnerRelayHub):
        def _dispatch_inbound(self, runner_id, epoch, frame):
            if frame["type"] == "run.completed":
                self._drop_connection(self._conns[runner_id], "test lost receipt")
            else:
                super()._dispatch_inbound(runner_id, epoch, frame)

    calls = []

    class Executor:
        async def execute(self, events, *_):
            calls.append(events[0].event_id)
            if interrupted:
                raise asyncio.CancelledError
            return Emit(messages=("done once",))

    affinity = WorkspaceAffinityStore(tmp_path / "hub.db")
    hub = DropReceipt(shared_token="test", affinity=affinity)
    host, port = await hub.start()

    def node():
        daemon = AutonomousNodeDaemon(runner_id="original", max_concurrent=1, state_dir=tmp_path / "node",
                                      executors_by_project={"demo": {"sde": Executor()}})
        return daemon, RunnerRelayAgent(daemon=daemon, hub_url=f"ws://{host}:{port}/ws/runner", token="test")

    daemon, agent = node()
    caps = FakeHubCaps(FakePermissions({}))
    bridge = AutonomousRunnerBridge(runner=hub, executor_id="sde", project_key="demo", node_wait_seconds=0)
    event = Event(inbox_id="demo:main", source="test", external_id="1", payload={})
    session = SessionRef(session_id="s", inbox_id=event.inbox_id)
    try:
        await agent.start()
        await agent.wait_connected()
        wait = await bridge.execute([event], session, caps)
        assert isinstance(wait, Suspend)
        assert AutonomousCheckpoint.load(wait.session_checkpoint).uncertain_run_id
        await agent.stop()
        daemon.close()
        wake = Event(inbox_id=event.inbox_id, source="timer:follow_up", external_id="wake",
                     payload={"event_type": "suspend.elapsed", "approval_request_id": wait.request_id})
        session = replace(session, checkpoint=wait.session_checkpoint, pending_request_id=wait.request_id)
        offline = await bridge.execute([wake], session, caps)
        assert isinstance(offline, Suspend)
        daemon, agent = node()
        await agent.start()
        await agent.wait_connected()
        result = await bridge.execute([wake], session, caps)
        assert isinstance(result, Emit)
        if interrupted:
            assert result.status == "failed" and "interrupted" in result.messages[0]
        else:
            assert result.messages == ("done once",)
        assert calls == [event.event_id]
    finally:
        await agent.stop()
        await hub.stop()
        daemon.close()
        affinity.close()


def test_new_message_stays_pending_until_receipt_is_reconciled(tmp_path):
    from agent_runtime.adapters.autonomous_bridge import receipt_hold
    from agent_runtime.adapters.storage_sqlite import SQLiteDatabase, SQLiteSessionStoreAdapter

    db = SQLiteDatabase(tmp_path / "hub.db")
    sessions = SQLiteSessionStoreAdapter(db)
    event = Event(inbox_id="demo:main", source="test", external_id="2", payload={}, correlation_key="task")
    session = SessionRef(session_id="s", inbox_id=event.inbox_id, correlation_key="task", status="suspended",
                         pending_request_id="node_receipt_abc")
    try:
        sessions.save(session)
        assert receipt_hold(event, sessions)
        wake = replace(event, source="timer:follow_up",
                       payload={"event_type": "suspend.elapsed", "approval_request_id": session.pending_request_id})
        assert receipt_hold(wake, sessions) is None
        sessions.save(replace(session, status="active", pending_request_id=None))
        assert receipt_hold(event, sessions) is None
    finally:
        db.close()
