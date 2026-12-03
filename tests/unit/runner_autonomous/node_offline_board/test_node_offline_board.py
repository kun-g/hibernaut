"""A task for an executor only an offline node serves waits for that node, and the dashboard names it, also after
the hub restarted while the node was away."""
import asyncio
from pathlib import Path

import pytest

from agent_runtime.adapters.autonomous_bridge import AutonomousRunnerBridge
from agent_runtime.adapters.autonomous_node import AutonomousNodeDaemon
from agent_runtime.adapters.autonomous_protocol import AutonomousCheckpoint
from agent_runtime.app.main import build_daemon
from agent_runtime.core.models import Silent
from dashboard.config import DashboardConfig
from dashboard.snapshot import _read_hb_data, node_wait_label
from runner.registry import WorkspaceAffinityStore
from runner.transport.relay_hub import RunnerRelayHub


class NodeSDE:
    async def execute(self, events, session, caps):
        return Silent()


def board(tmp_path: Path, db: Path) -> dict:
    missing = tmp_path / "missing"
    cfg = DashboardConfig(hb_root=missing, hb_config_path=missing, hb_db_path=db, ledger_db_path=missing,
                          runs_dir=missing, outbox_dir=missing, hub_deploy_dir=missing, sb_config_path=missing,
                          tb_config_path=missing, tb_env_path=missing, hub_base_url="http://127.0.0.1:9")
    return _read_hb_data(cfg, {"by_pid": {}})


@pytest.mark.parametrize("restarted", [False, True])
def test_waiting_task_names_the_offline_node(tmp_path, restarted):
    asyncio.run(_exercise(tmp_path, restarted))


async def _exercise(tmp_path, restarted):
    affinity = WorkspaceAffinityStore(tmp_path / "aff.db")
    hub = RunnerRelayHub(shared_token="test", affinity=affinity)
    mbp = AutonomousNodeDaemon(runner_id="mbp-auto", max_concurrent=1, executors_by_project={"demo": {"sde": NodeSDE()}})
    hub.register_local_node(mbp)
    hub.unregister_local_node("mbp-auto")
    if restarted:
        await hub.stop()
        affinity.close()
        affinity = WorkspaceAffinityStore(tmp_path / "aff.db")
        hub = RunnerRelayHub(shared_token="test", affinity=affinity)
    bridge = AutonomousRunnerBridge(runner=hub, executor_id="sde", project_key="demo", node_wait_seconds=0)
    daemon = build_daemon(db_path=tmp_path / "hub.db", memory_root=tmp_path / "memory",
                          executors_factory=lambda _: {"sde": bridge}, project_default_executor="sde")
    try:
        daemon.handler.ingest(inbox_id="demo:main", source="test", external_id="e1",
                              payload={"executor_id": "sde", "requirements": "make a change"})
        await daemon.pool._worker_factory("demo:main", "test").process_inbox("demo:main")
        [session] = [s for s in daemon.sessions.list_sessions(inbox_id="demo:main") if s.status == "suspended"]
        checkpoint = AutonomousCheckpoint.load(session.checkpoint)
        assert checkpoint is not None and checkpoint.waiting_node
        assert (checkpoint.offline_nodes, checkpoint.busy_nodes) == (("mbp-auto",), ())
        [card] = board(tmp_path, tmp_path / "hub.db")["suspended_sessions"]
        assert card["session_id"] == session.session_id
        assert card["wait_label"] == "等 mbp-auto 上线"
    finally:
        await hub.stop()
        mbp.close()
        affinity.close()
        daemon.close()


@pytest.mark.parametrize(("checkpoint", "label"), [
    ({"offline_nodes": ["mbp-auto"], "busy_nodes": ["codex-lab-auto"]}, "等 mbp-auto 上线或等 codex-lab-auto 空出槽位"),
    ({"busy_nodes": ["mbp-auto"]}, "等 mbp-auto 空出槽位"),
    ({}, "等能跑 sde 的节点上线"),
])
def test_wait_label_says_what_the_task_waits_for(checkpoint, label):
    assert node_wait_label({"kind": "autonomous_checkpoint", "waiting_node": True, **checkpoint}, "sde") == label


def test_other_suspensions_keep_the_approval_label():
    assert node_wait_label({"kind": "autonomous_checkpoint", "waiting_node": False}, "sde") == ""
    assert node_wait_label({"sde": {"stage": "needs_input"}}, "sde") == ""
