from contextlib import asynccontextmanager

from agent_runtime.adapters.autonomous_node import AutonomousNodeDaemon
from agent_runtime.adapters.autonomous_protocol import AutonomousCheckpoint
from agent_runtime.app.config import parse_config
from agent_runtime.app.main import build_daemon_from_config
from agent_runtime.core.models import Event, SessionRef, Suspend
from tests.support.autonomous_runner import autonomous_request
from tests.support.sde_executor import make_base_repo
from tests.unit.runner_autonomous.hub_config.test_hub_config import _base_hb_raw


@asynccontextmanager
async def waiting_receipt(root, monkeypatch):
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
        worker = daemon.pool._worker_factory(session.inbox_id, "test")
        yield daemon, hub, node, session, wake, worker
    finally:
        await daemon.runner.stop()
        node.close()
        daemon.close()
