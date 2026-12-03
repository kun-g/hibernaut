import asyncio
import threading

import pytest

from agent_runtime.adapters.autonomous_bridge import AutonomousRunnerBridge
from agent_runtime.adapters.autonomous_node import AutonomousNodeDaemon
from agent_runtime.adapters.autonomous_protocol import AutonomousCheckpoint
from agent_runtime.app.main import build_daemon
from agent_runtime.core.models import Event, SessionRef, Silent, Suspend
from runner.protocol import ReclaimRequest, ReclaimResult
from runner.registry import WorkspaceAffinityStore
from runner.transport.relay_hub import RunnerRelayHub
from tests.support.autonomous_runner import autonomous_request


@pytest.mark.parametrize("occupant", ["writer", "reclaim_blocked", "reclaim_done"])
def test_approved_continuation_waits_for_original_workspace(tmp_path, occupant):
    asyncio.run(_exercise(tmp_path, occupant))


async def _exercise(tmp_path, occupant):
    entered, release = threading.Event(), threading.Event()
    resumed = []

    class Executor:
        async def execute(self, events, session, caps):
            if session is None:
                entered.set()
                assert await asyncio.to_thread(release.wait, 10)
            else:
                resumed.append(([e.event_id for e in events], session.checkpoint, session.pending_request_id))
            return Silent()

    def reclaim(req, registered):
        assert registered
        entered.set()
        assert release.wait(10)
        if occupant == "reclaim_done":
            return ReclaimResult(reclaimed=True, status="reclaimed", reason="released")
        return ReclaimResult(reclaimed=False, status="blocked", reason="unmerged work")

    affinity = WorkspaceAffinityStore(tmp_path / "aff.db")
    hub = RunnerRelayHub(shared_token="test", affinity=affinity)
    node = AutonomousNodeDaemon(runner_id="mac", max_concurrent=2, executors_by_project={"demo": {"sde": Executor()}},
                                reclaim_handler=reclaim)
    node.worktrees.register(namespace="hb", project_key="demo", owner_scope="demo:main", work_key="w")
    hub.register_local_node(node)
    class OtherExecutor:
        async def execute(self, *_):
            raise AssertionError("the approval followed a free slot on the wrong node")

    other = AutonomousNodeDaemon(runner_id="other", max_concurrent=3, executors_by_project={"demo": {"sde": OtherExecutor()}})
    hub.register_local_node(other)
    bridge = AutonomousRunnerBridge(runner=hub, executor_id="sde", project_key="demo", node_wait_seconds=.025)
    daemon = build_daemon(db_path=tmp_path / "hub.db", memory_root=tmp_path / "memory",
                          executors_factory=lambda _: {"sde": bridge}, project_default_executor="sde")
    if occupant == "writer":
        live = asyncio.create_task(hub.run(autonomous_request("run_writer")))
    else:
        live = asyncio.create_task(hub.reclaim_workspace(ReclaimRequest(namespace="hb", project_key="demo",
                                                                       owner_scope="demo:main", work_key="w")))
    try:
        assert await asyncio.to_thread(entered.wait, 3)
        original = AutonomousCheckpoint(work_key="w", runner_id="mac", inner_checkpoint="saved",
                                        pending_request_id="req_approval", inner_executor_session_id="cli")
        session = SessionRef(session_id="s", inbox_id="demo:main", executor_id="sde", status="suspended",
                             pending_request_id="req_approval", checkpoint=original.dump(), work_key="w")
        daemon.sessions.save(session)
        approval = Event(inbox_id=session.inbox_id, session_id="s", source="test", external_id="approved",
                         payload={"event_type": "approval.decided", "approval_request_id": "req_approval", "approved": True})
        daemon.inbox.append(approval)
        worker = daemon.pool._worker_factory(session.inbox_id, "test")
        [report] = await worker.process_inbox(session.inbox_id)
        assert isinstance(report.outcome, Suspend)
        stored = daemon.sessions.get("s")
        assert stored.status == "suspended"
        waiting = AutonomousCheckpoint.load(stored.checkpoint)
        assert (waiting.runner_id, waiting.inner_checkpoint, waiting.pending_request_id) == ("mac", "saved", "req_approval")
        assert waiting.inner_executor_session_id == "cli" and waiting.uncertain_run_id is None
        assert [e.event_id for e in waiting.pending_events] == [approval.event_id]
        assert not resumed
        release.set()
        await live
        if occupant == "reclaim_done":
            assert not hub.affinity.lookup(namespace="hb", project_key="demo", owner_scope=session.inbox_id, work_key="w")
        for sequence in ("wake", "duplicate-wake"):
            daemon.inbox.append(Event(inbox_id=session.inbox_id, session_id="s", source="timer:follow_up", external_id=sequence,
                                      payload={"event_type": "suspend.elapsed", "approval_request_id": stored.pending_request_id}))
            await worker.process_inbox(session.inbox_id)
        assert resumed == [([approval.event_id], "saved", "req_approval")]
        assert daemon.sessions.get("s").status == "active"
    finally:
        release.set()
        await live
        await hub.stop()
        node.close()
        other.close()
        affinity.close()
        daemon.close()
