from __future__ import annotations

import asyncio
from pathlib import Path

from agent_runtime.adapters.autonomous_bridge import AutonomousRunnerBridge
from agent_runtime.adapters.autonomous_node import AutonomousNodeDaemon
from agent_runtime.adapters.autonomous_protocol import AutonomousCheckpoint
from agent_runtime.core.models import (
    Emit,
    Event,
    PermissionDecision,
    SessionRef,
    Suspend,
)
from runner.protocol import ReclaimRequest, ReclaimResult
from runner.registry import WorkspaceAffinityStore
from runner.transport.relay_client import RunnerRelayAgent
from runner.transport.relay_hub import RunnerRelayHub
from tests.support.autonomous_runner import FakeAutonomousSDE, FakeHubCaps, FakePermissions


def test_autonomous_v2_suspend_frees_slot_and_resumes_on_original_node(tmp_path: Path) -> None:
    asyncio.run(_test_suspend_frees_slot_and_resumes(tmp_path))


async def _test_suspend_frees_slot_and_resumes(tmp_path: Path) -> None:
    affinity = WorkspaceAffinityStore(tmp_path / "affinity.db")
    hub = RunnerRelayHub(shared_token="secret-v2", affinity=affinity)
    host, port = await hub.start("127.0.0.1", 0)
    hub_url = f"ws://{host}:{port}/ws/runner"

    reclaimed: list[str] = []

    def _on_reclaim(req: ReclaimRequest, registered: bool) -> ReclaimResult:
        assert registered
        reclaimed.append(req.work_key)
        return ReclaimResult(reclaimed=True, status="reclaimed", reason="cleaned")

    mbp_exec = FakeAutonomousSDE("mbp")
    mm5_exec = FakeAutonomousSDE("mm5")

    mbp_daemon = AutonomousNodeDaemon(
        runner_id="mbp",
        max_concurrent=2,
        executors_by_project={"hibernaut": {"sde": mbp_exec}},
        interactive_surface="orca",
        state_dir=tmp_path / "mbp_state",
        reclaim_handler=_on_reclaim,
    )
    mm5_daemon = AutonomousNodeDaemon(
        runner_id="mm5",
        max_concurrent=1,
        executors_by_project={"hibernaut": {"sde": mm5_exec}},
        interactive_surface="orca",
        state_dir=tmp_path / "mm5_state",
    )

    mbp_agent = RunnerRelayAgent(daemon=mbp_daemon, hub_url=hub_url, token="secret-v2")
    mm5_agent = RunnerRelayAgent(daemon=mm5_daemon, hub_url=hub_url, token="secret-v2")

    try:
        await mbp_agent.start()
        await mm5_agent.start()
        await mbp_agent.wait_connected()
        await mm5_agent.wait_connected()

        bridge = AutonomousRunnerBridge(
            runner=hub,
            executor_id="sde",
            project_key="hibernaut",
            timeout_seconds=30.0,
            node_wait_seconds=1.0,
            node_wait_retry_seconds=15,
            interactive=True,
        )

        # Turn 1: pr.merge defers -> runs on mbp (2 free slots > mm5's 1), suspends, frees mbp slot immediately.
        perms1 = FakePermissions(
            {
                "sde.launch": PermissionDecision(action="allow"),
                "pr.merge": PermissionDecision(action="defer", reason="needs human approval"),
            }
        )
        ev1 = Event(inbox_id="hb:main", source="feishu", external_id="e1", payload={"text": "implement v2", "reply_target": "original"})
        out1 = await bridge.execute([ev1], None, FakeHubCaps(perms1))

        assert isinstance(out1, Suspend)
        assert out1.request_id == "req_merge_42"
        assert out1.executor_session_id == "claude:sess_1@mbp"
        # N1-A: mbp must have freed its slot immediately on Suspend.
        assert mbp_daemon.capabilities_sync().slots.active_runs == 0
        assert mbp_daemon.capabilities_sync().slots.available == 2

        wrapped = AutonomousCheckpoint.load(out1.session_checkpoint)
        assert wrapped is not None
        assert wrapped.runner_id == "mbp"
        assert wrapped.notice_route == {"reply_target": "original"}
        assert wrapped.inner_checkpoint == '{"phase":"await_merge","pr":42}'
        assert any(name == "pr.merge" for name, _ in perms1.checked)

        # Simulate mbp temporarily going offline -> Hub returns timed Suspend without approval card, keeping checkpoint.
        await mbp_agent.stop()
        await asyncio.sleep(0.05)

        saved_session = SessionRef(
            session_id="sess_1",
            inbox_id="hb:main",
            work_key=wrapped.work_key,
            executor_id="sde",
            executor_session_id=out1.executor_session_id,
            status="suspended",
            checkpoint=out1.session_checkpoint,
            pending_request_id=out1.request_id,
        )
        perms2 = FakePermissions(
            {
                "sde.launch": PermissionDecision(action="allow"),
                "pr.merge": PermissionDecision(action="allow"),
            }
        )
        ev_approve = Event(inbox_id="hb:main", source="feishu", external_id="e2", payload={"text": "approved"})
        out_wait = await bridge.execute([ev_approve], saved_session, FakeHubCaps(perms2))
        assert isinstance(out_wait, Suspend)
        assert out_wait.prompt == ""
        assert out_wait.resume_after_seconds == 15
        # mm5 must NOT steal the task even though it is online.
        assert len(mm5_exec.calls) == 0
        wait_cp = AutonomousCheckpoint.load(out_wait.session_checkpoint)
        assert wait_cp is not None and wait_cp.runner_id == "mbp"
        assert wait_cp.notice_route == wrapped.notice_route
        assert wait_cp.inner_checkpoint == '{"phase":"await_merge","pr":42}'

        # Reconnect mbp -> resumed turn routes back to mbp with the exact inner checkpoint and completes PRDelivery!
        mbp_agent2 = RunnerRelayAgent(daemon=mbp_daemon, hub_url=hub_url, token="secret-v2")
        try:
            await mbp_agent2.start()
            await mbp_agent2.wait_connected()
            wait_session = SessionRef(
                session_id="sess_1",
                inbox_id="hb:main",
                work_key=wait_cp.work_key,
                executor_id="sde",
                executor_session_id=out_wait.executor_session_id,
                status="suspended",
                checkpoint=out_wait.session_checkpoint,
                pending_request_id=out_wait.request_id,
            )
            timer = Event(inbox_id="hb:main", source="timer:follow_up", external_id="wake",
                          payload={"event_type": "suspend.elapsed", "approval_request_id": out_wait.request_id})
            out2 = await bridge.execute([timer], wait_session, FakeHubCaps(perms2))
            assert isinstance(out2, Emit)
            assert out2.status == "done"
            assert out2.delivery is not None and out2.delivery.state == "merged"
            assert out2.telemetry is not None and out2.telemetry.runner_id == "mbp"
            assert mbp_exec.calls[-1] == ('{"phase":"await_merge","pr":42}', ["approved"])
            assert wrapped.work_key in reclaimed
        finally:
            await mbp_agent2.stop()
    finally:
        await mm5_agent.stop()
        await hub.stop()
        mbp_daemon.close()
        mm5_daemon.close()
        affinity.close()
