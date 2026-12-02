from __future__ import annotations

import asyncio
from pathlib import Path

from agent_runtime.adapters.autonomous_bridge import AutonomousRunnerBridge
from agent_runtime.adapters.autonomous_node import AutonomousNodeDaemon
from agent_runtime.core.models import (
    Emit,
    Event,
    PermissionDecision,
)
from runner.registry import WorkspaceAffinityStore
from runner.transport.relay_client import RunnerRelayAgent
from runner.transport.relay_hub import RunnerRelayHub
from tests.support.autonomous_runner import FakeAutonomousSDE, FakeHubCaps, FakePermissions


def test_autonomous_v2_three_machine_equalization_host_peer_node(tmp_path: Path) -> None:
    asyncio.run(_test_three_machine_equalization(tmp_path))


async def _test_three_machine_equalization(tmp_path: Path) -> None:
    # N3-A: Control Host registers its own AutonomousNodeDaemon via hub.register_local_node(...)
    # and competes on equal footing with remote WS nodes (mm5).
    affinity = WorkspaceAffinityStore(tmp_path / "affinity_n3.db")
    hub = RunnerRelayHub(shared_token="secret-n3", affinity=affinity)
    host, port = await hub.start("127.0.0.1", 0)
    hub_url = f"ws://{host}:{port}/ws/runner"

    host_exec = FakeAutonomousSDE("host")
    mm5_exec = FakeAutonomousSDE("mm5")

    host_daemon = AutonomousNodeDaemon(
        runner_id="host",
        max_concurrent=3,
        executors_by_project={"hibernaut": {"sde": host_exec}},
        state_dir=tmp_path / "host_state",
    )
    mm5_daemon = AutonomousNodeDaemon(
        runner_id="mm5",
        max_concurrent=1,
        executors_by_project={"hibernaut": {"sde": mm5_exec}},
        state_dir=tmp_path / "mm5_state",
    )
    mm5_agent = RunnerRelayAgent(daemon=mm5_daemon, hub_url=hub_url, token="secret-n3")

    try:
        hub.register_local_node(host_daemon)
        await mm5_agent.start()
        await mm5_agent.wait_connected()

        bridge = AutonomousRunnerBridge(
            runner=hub,
            executor_id="sde",
            project_key="hibernaut",
            timeout_seconds=30.0,
            node_wait_seconds=1.0,
        )
        perms = FakePermissions(
            {
                "sde.launch": PermissionDecision(action="allow"),
                "pr.merge": PermissionDecision(action="allow"),
            }
        )
        ev = Event(inbox_id="hb:main", source="feishu", external_id="e_n3", payload={"text": "equalized run"})
        out = await bridge.execute([ev], None, FakeHubCaps(perms))

        assert isinstance(out, Emit)
        assert out.status == "done"
        assert out.delivery is not None and out.delivery.state == "merged"
        # host had 3 slots vs mm5's 1 slot -> routed directly to host peer node with zero deadlock on permissions!
        assert out.telemetry is not None and out.telemetry.runner_id == "host"
        assert len(host_exec.calls) == 1
        assert any(name == "pr.merge" for name, _ in perms.checked)
    finally:
        await mm5_agent.stop()
        await hub.stop()
        host_daemon.close()
        mm5_daemon.close()
        affinity.close()
