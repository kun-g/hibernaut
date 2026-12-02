import asyncio
import json

from agent_runtime.adapters.autonomous_bridge import AutonomousRunnerBridge
from agent_runtime.adapters.autonomous_node import AutonomousNodeDaemon
from agent_runtime.adapters.autonomous_protocol import AutonomousCheckpoint, deserialize_session, serialize_session
from agent_runtime.core.models import Event, ForwardSpec, PermissionDecision, SessionRef, Suspend, TaskLink
from runner.registry import WorkspaceAffinityStore
from runner.transport.relay_hub import RunnerRelayHub
from tests.support.autonomous_runner import FakePermissions, HubMemoryCaps, isolated_sde


def test_delegated_followup_uses_registered_parent_worktree(tmp_path):
    asyncio.run(_exercise(tmp_path))


async def _exercise(tmp_path):
    sde, db = isolated_sde(tmp_path / "node")
    affinity = WorkspaceAffinityStore(tmp_path / "aff.db")
    hub = RunnerRelayHub(shared_token="test", affinity=affinity)
    node = AutonomousNodeDaemon(runner_id="node", max_concurrent=1, executors_by_project={"demo": {"sde": sde}})
    hub.register_local_node(node)
    bridge = AutonomousRunnerBridge(runner=hub, executor_id="sde", project_key="demo")
    event = Event(inbox_id="demo:task-42", source="test", external_id="1", payload={"requirements": "next"},
                  correlation_key="task:42")
    session = SessionRef(session_id="s", inbox_id=event.inbox_id, work_key="parent-wk",
                         forward=ForwardSpec(target_inbox=event.inbox_id, work_key="parent-wk", origin_key="origin"),
                         task_link=TaskLink(task_id="child", trace_id="trace", hop_count=1))
    try:
        assert deserialize_session(serialize_session(session)) == session
        result = await bridge.execute([event], session, HubMemoryCaps(FakePermissions({"sde.launch": PermissionDecision(action="defer")})))
        assert isinstance(result, Suspend)
        cp = AutonomousCheckpoint.load(result.session_checkpoint)
        assert cp.work_key == json.loads(cp.inner_checkpoint)["sde"]["work_key"] == "parent-wk"
        assert [row["work_key"] for row in node.worktrees.list_ready_work_keys()] == ["parent-wk"]
    finally:
        await hub.stop()
        node.close()
        affinity.close()
        db.close()
