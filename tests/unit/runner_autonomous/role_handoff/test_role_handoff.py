import asyncio

import pytest

from agent_runtime.adapters.autonomous_bridge import AutonomousRunnerBridge
from agent_runtime.adapters.autonomous_node import AutonomousNodeDaemon
from agent_runtime.adapters.autonomous_protocol import AutonomousCheckpoint
from agent_runtime.app.main import build_daemon
from agent_runtime.core.models import Emit, ForwardSpec, SessionRef
from runner.registry import WorkspaceAffinityStore
from runner.transport.relay_hub import RunnerRelayHub


@pytest.mark.parametrize(("prior_role", "checkpoint"), [
    ("other", None), ("other", AutonomousCheckpoint(work_key="old", runner_id="other-node").dump()), (None, None),
])
def test_first_turn_for_another_role_preserves_only_task_context(tmp_path, prior_role, checkpoint):
    asyncio.run(_exercise(tmp_path, prior_role, checkpoint))


async def _exercise(tmp_path, prior_role, checkpoint):
    seen = []

    class NodeSDE:
        async def execute(self, events, session, caps):
            seen.append(session)
            return Emit(messages=("from node",), executor_session_id="new-native")

    affinity = WorkspaceAffinityStore(tmp_path / "aff.db")
    hub = RunnerRelayHub(shared_token="test", affinity=affinity)
    node = AutonomousNodeDaemon(runner_id="mac", max_concurrent=1, executors_by_project={"demo": {"sde": NodeSDE()}})
    hub.register_local_node(node)
    bridge = AutonomousRunnerBridge(runner=hub, executor_id="sde", project_key="demo", node_wait_seconds=0)
    daemon = build_daemon(db_path=tmp_path / "hub.db", memory_root=tmp_path / "memory",
                          executors_factory=lambda _: {"sde": bridge}, project_default_executor="sde")
    inbox = "demo:main"
    original = SessionRef(session_id="child", inbox_id=inbox, executor_id=prior_role, executor_session_id="cli@other-node",
                          checkpoint=checkpoint, work_key="parent-work", parent_session_id="parent",
                          forward=ForwardSpec(target_inbox=inbox, work_key="parent-work"))
    try:
        daemon.sessions.save(original)
        daemon.handler.ingest(inbox_id=inbox, source="test", external_id="first", session_id="child",
                              payload={"executor_id": "sde", "requirements": "make a change"})
        reports = await daemon.pool._worker_factory(inbox, "test").process_inbox(inbox)
        assert reports[-1].outcome.messages == ("from node",)
        [received] = seen
        assert received.executor_id == "sde" and received.executor_session_id is None
        assert received.checkpoint is None and received.pending_request_id is None
        assert received.forward.work_key == received.work_key == original.work_key
        assert received.parent_session_id == original.parent_session_id
        assert daemon.sessions.get("child").executor_session_id == "autonomous:new-native@mac"
    finally:
        await hub.stop()
        node.close()
        affinity.close()
        daemon.close()
