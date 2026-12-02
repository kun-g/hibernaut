import asyncio
import sys
from pathlib import Path

from agent_runtime.adapters.autonomous_bridge import AutonomousRunnerBridge
from agent_runtime.adapters.autonomous_protocol import AutonomousCheckpoint
from agent_runtime.core.models import Event, PermissionDecision, Suspend
from runner.registry import WorkspaceAffinityStore
from runner.transport.relay_hub import RunnerRelayHub
from tests.support.autonomous_runner import FakeHubCaps, FakePermissions
from tests.support.sde_executor import make_base_repo


def test_node_service_suspends_real_sde_in_task_inbox_worktree(tmp_path: Path):
    asyncio.run(_run_service(tmp_path))


async def _run_service(root: Path):
    repo = make_base_repo(root)
    token = "autonomous-node-local-test-token"
    token_file = root / "token"
    token_file.write_text(token)
    token_file.chmod(0o600)
    (root / "hb.toml").write_text(f"""
[runtime]
default_executor = "sde"
db_path = "{root}/hub.db"
[projects.demo]
inbox_id = ["demo:main", "demo:task-[0-9]+"]
repo = "local/demo"
checkout = "{repo}"
worktree_backend = "git"
terminal_backend = "none"
[executors.sde]
role = "sde"
interactive = false
review = false
""")
    affinity = WorkspaceAffinityStore(root / "affinity.db")
    hub = RunnerRelayHub(shared_token=token, affinity=affinity)
    host, port = await hub.start("127.0.0.1", 0)
    config = root / "node.toml"
    config.write_text(f"""
[runner]
runner_id = "test-node"
state_dir = "state"
[relay]
url = "ws://{host}:{port}/ws/runner"
token_file = "token"
[hibernaut]
config_path = "hb.toml"
""")
    node = await asyncio.create_subprocess_exec(sys.executable, "-m", "agent_runtime.app.autonomous_node",
                                                "--config", str(config))
    try:
        bridge = AutonomousRunnerBridge(runner=hub, executor_id="sde", project_key="demo", node_wait_seconds=5)
        event = Event(inbox_id="demo:task-42", source="test", external_id="1", payload={"requirements": "local task"},
                      correlation_key="task:42")
        permissions = FakePermissions({"sde.launch": PermissionDecision(action="defer", reason="test approval")})
        outcome = await asyncio.wait_for(bridge.execute([event], None, FakeHubCaps(permissions)), 15)
        assert isinstance(outcome, Suspend)
        checkpoint = AutonomousCheckpoint.load(outcome.session_checkpoint)
        assert checkpoint is not None and checkpoint.runner_id == "test-node"
        tool, args = permissions.checked[-1]
        assert tool == "sde.launch"
        worktree = Path(args["workdir"])
        assert worktree.is_relative_to(root.resolve()) and worktree != repo and worktree.is_dir()
    finally:
        if node.returncode is None:
            node.terminate()
        try:
            await asyncio.wait_for(node.wait(), 5)
        finally:
            if node.returncode is None:
                node.kill()
                await node.wait()
            await hub.stop()
            affinity.close()
