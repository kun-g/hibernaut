from __future__ import annotations

import asyncio
import subprocess
import sys
from pathlib import Path
from typing import Any

from agent_runtime.adapters.remote_sde import RemoteBranchArtifact, RemoteSDEExecutor
from agent_runtime.core.models import Emit, Event, SessionRef, Suspend
from runner.cli_drivers import TemplateCLIDriver
from runner.config import NamespacePolicy, ProjectCheckout, RunnerConfig
from runner.daemon import RunnerDaemon
from runner.orca_terminal import OrcaCLIDriver, OrcaTerminalSession
from runner.registry import WorkspaceAffinityStore
from runner.transport.relay_client import RunnerRelayAgent
from runner.transport.relay_hub import RunnerRelayHub
from runner.workspace_guard import workspace_write_refusal
from tests.support.runner_writable_sde import DummyCaps, FakeOrca, init_repo_with_remote


def test_remote_sde_end_to_end_push_review_reclaim_and_offline_hard_affinity(tmp_path: Path) -> None:
    repo_mm5 = tmp_path / "repo_mm5"
    bare_mm5 = init_repo_with_remote(repo_mm5)
    repo_mbp = tmp_path / "repo_mbp"
    init_repo_with_remote(repo_mbp)

    py = sys.executable
    # Simulated SDE coding CLI that writes a file, commits it to the hb-* worktree, and outputs JSON summary
    code_script = (
        "import json, subprocess; from pathlib import Path; "
        "Path('feature.py').write_text('x = 42\\n'); "
        "subprocess.run(['git', 'add', 'feature.py'], check=True); "
        "subprocess.run(['git', 'commit', '-m', 'feat: add feature'], check=True, capture_output=True); "
        "print(json.dumps({'summary': 'implemented feature.py'}))"
    )

    def _make_node(runner_id: str, repo: Path) -> RunnerDaemon:
        cfg = RunnerConfig(
            runner_id=runner_id,
            max_concurrent=2,
            worktree_backend="git",
            interactive_surface="orca",
            readonly_only=False,
            namespaces={"hb": NamespacePolicy(namespace="hb", prefix="hb", allowed_callers=("hibernaut",))},
            projects={"hibernaut": ProjectCheckout(project_key="hibernaut", checkout_path=repo)},
            state_dir=tmp_path / f"state_{runner_id}",
            logs_dir=tmp_path / f"logs_{runner_id}",
        )
        drv = OrcaCLIDriver(
            base=TemplateCLIDriver(
                executor_id="sde",
                driver_kind="custom",
                command=py,
                args=("-c", code_script),
                calls_tools=False,
                tool_hook=None,
            ),
            interactive_surface="orca",
        )
        return RunnerDaemon(
            cfg,
            drivers={"sde": drv},
            tool_guard=workspace_write_refusal,
            orca_terminal=OrcaTerminalSession(
                runner_id=runner_id, logs_dir=tmp_path / f"logs_{runner_id}", orca=FakeOrca(), poll_interval=0.05
            ),
        )

    mm5_daemon = _make_node("mac-mini", repo_mm5)
    mbp_daemon = _make_node("my-mbp", repo_mbp)
    affinity = WorkspaceAffinityStore(tmp_path / "hub_affinity.db")
    hub = RunnerRelayHub(shared_token="tok-writable-sde", affinity=affinity, heartbeat_seconds=10.0)

    reviewed: list[RemoteBranchArtifact] = []

    async def _on_branch(art: RemoteBranchArtifact, caps: Any) -> tuple[bool, str]:
        del caps
        reviewed.append(art)
        return (True, "LGTM")

    async def _scenario() -> None:
        host, port = await hub.start("127.0.0.1", 0)
        url = f"ws://{host}:{port}/ws/runner"
        mm5_agent = RunnerRelayAgent(daemon=mm5_daemon, hub_url=url, token="tok-writable-sde")
        mbp_agent = RunnerRelayAgent(daemon=mbp_daemon, hub_url=url, token="tok-writable-sde")
        await mm5_agent.start()
        await mm5_agent.wait_connected()

        sde = RemoteSDEExecutor(
            runner=hub,
            executor_id="sde",
            project_key="hibernaut",
            interactive=True,
            push_branch=True,
            authorize_tools=False,
            on_branch_ready=_on_branch,
        )
        ev = Event(inbox_id="proj:hibernaut", source="github", external_id="e1", payload={"title": "Feat", "body": "Add x=42"})
        sess = SessionRef(session_id="sess_w1", inbox_id="proj:hibernaut", correlation_key="github:kun-g/hibernaut#210")

        # 1. Dispatch writable interactive SDE run -> runs on mac-mini, commits, pushes hb/issue-210, triggers review
        outcome = await sde.execute([ev], sess, DummyCaps())  # type: ignore[arg-type]
        assert isinstance(outcome, Emit)
        assert outcome.status == "done"
        assert "runner=mac-mini" in outcome.messages[0]
        assert "Review: pass" in outcome.messages[0]
        assert len(reviewed) == 1
        assert reviewed[0].branch == "hb/issue-210"

        # Verify remote bare repo actually received hb/issue-210
        remote_heads = subprocess.run(["git", "branch", "-a"], cwd=bare_mm5, check=True, capture_output=True, text=True).stdout
        assert "hb/issue-210" in remote_heads

        # 2. Bring MBP online, take mac-mini offline -> follow-up on same work_key MUST stay pinned (Suspend), never drift to MBP
        await mbp_agent.start()
        await mbp_agent.wait_connected()
        await mm5_agent.stop()
        await asyncio.sleep(0.15)

        offline_outcome = await sde.execute([ev], sess, DummyCaps())  # type: ignore[arg-type]
        assert isinstance(offline_outcome, Suspend)
        assert "mac-mini" in offline_outcome.prompt

        # 3. Reconnect mac-mini and reclaim remote worktree with merged_head_sha
        mm5_agent2 = RunnerRelayAgent(daemon=mm5_daemon, hub_url=url, token="tok-writable-sde")
        await mm5_agent2.start()
        await mm5_agent2.wait_connected()
        rec = await sde.reclaim_merged(
            owner_scope="proj:hibernaut",
            work_key="github:kun-g/hibernaut#210",
            merged_head_sha=reviewed[0].head_sha,
        )
        assert rec.reclaimed is True

        await mm5_agent2.stop()
        await mbp_agent.stop()
        await hub.stop()

    asyncio.run(_scenario())
    mm5_daemon.close()
    mbp_daemon.close()
    affinity.close()
