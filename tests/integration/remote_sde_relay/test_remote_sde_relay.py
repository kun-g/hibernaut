# The sde role on writable relay nodes: the node pushes the hb/* branch, the outcome names it, a workspace stays on its
# node while that node is offline, and tool approvals work as they do for every relay executor.
from __future__ import annotations

import asyncio
import json
from pathlib import Path
from typing import Any

from agent_runtime.adapters.remote_sde import RemoteBranchArtifact, RemoteSDEExecutor
from agent_runtime.core.models import Emit, Suspend
from runner.registry import WorkspaceAffinityStore
from runner.transport.relay_client import RunnerRelayAgent
from runner.transport.relay_hub import RunnerRelayHub
from tests.support.runner_tool_gate import CLEANUP, Caps, Node, Policy, answer, event, plan, session, suspended
from tests.support.writable_sde import FakeOrca, init_git_repo, remote_heads, until, writable_daemon

WORK_KEY = "github:kun-g/hibernaut#7"


def test_branch_review_offline_hold_and_resume_on_the_same_node(tmp_path: Path) -> None:
    mm5_bare = init_git_repo(tmp_path / "repo-mm5")
    init_git_repo(tmp_path / "repo-mbp")
    mm5 = writable_daemon(tmp_path, "mac-mini", tmp_path / "repo-mm5", orca=FakeOrca())
    mbp = writable_daemon(tmp_path, "my-mbp", tmp_path / "repo-mbp", orca=FakeOrca())
    affinity = WorkspaceAffinityStore(tmp_path / "affinity.db")
    hub = RunnerRelayHub(shared_token="t0k", affinity=affinity)
    reviewed: list[RemoteBranchArtifact] = []

    async def review(artifact: RemoteBranchArtifact, caps: Any) -> tuple[bool, str]:
        reviewed.append(artifact)
        return True, "LGTM"

    async def scenario() -> None:
        host, port = await hub.start()
        url = f"ws://{host}:{port}/ws/runner"

        def agent(daemon: Any) -> RunnerRelayAgent:
            return RunnerRelayAgent(daemon=daemon, hub_url=url, token="t0k")

        mm5_agent, mbp_agent = agent(mm5), agent(mbp)
        await mm5_agent.start()
        await mm5_agent.wait_connected()
        sde = RemoteSDEExecutor(runner=hub, executor_id="sde", project_key="hibernaut", interactive=True,
                                executor_calls_tools=False, authorize_tools=False, node_wait_seconds=0.0,
                                on_branch_ready=review)
        caps = Caps(Policy())
        task = event("Add x=42", title="Feat")

        done = await sde.execute([task], session(), caps)  # type: ignore[arg-type]
        assert isinstance(done, Emit) and done.status == "done", done
        (message,) = done.messages
        assert message.startswith("[sde] done on runner=mac-mini\nBranch: hb/issue-7 | HEAD: ")
        assert message.endswith("Review: pass — LGTM")
        assert [(a.runner_id, a.branch) for a in reviewed] == [("mac-mini", "hb/issue-7")]
        assert remote_heads(mm5_bare)["hb/issue-7"] == reviewed[0].head_sha
        # The CLI session is the node's: a later Run resumes it there only.
        assert done.executor_session_id is None or done.executor_session_id.endswith("@mac-mini")

        await mbp_agent.start()
        await mbp_agent.wait_connected()
        await mm5_agent.stop()
        await until(lambda: [r.runner_id for r in hub.registry.list_online()] == ["my-mbp"])

        held = await sde.execute([event("also rename it")], session(), caps)  # type: ignore[arg-type]
        assert isinstance(held, Suspend), held
        assert "mac-mini" in held.prompt and held.request_id in held.prompt
        # Approved while the node is still away: asked again, nothing runs on the other machine.
        again = await sde.execute([answer(held, True)], suspended(held), caps)  # type: ignore[arg-type]
        assert isinstance(again, Suspend)
        assert not list((tmp_path / "logs-my-mbp").rglob("*.log")), "the work did not move to the other machine"
        stopped = await sde.execute([answer(again, False)], suspended(again), caps)  # type: ignore[arg-type]
        assert isinstance(stopped, Emit) and stopped.status == "stopped"

        held = await sde.execute([event("also rename it")], session(), caps)  # type: ignore[arg-type]
        assert isinstance(held, Suspend)
        mm5_back = agent(mm5)
        await mm5_back.start()
        await mm5_back.wait_connected()
        resumed = await sde.execute([answer(held, True)], suspended(held), caps)  # type: ignore[arg-type]
        assert isinstance(resumed, Emit) and resumed.status == "done", resumed
        assert "runner=mac-mini" in resumed.messages[0]
        # The resumed Run gets the task it was suspended with, not the approval.
        assert json.dumps("also rename it") in resumed.messages[0]

        merged = remote_heads(mm5_bare)["hb/issue-7"]
        reclaimed = await sde.reclaim_merged(owner_scope="proj:hibernaut", work_key=WORK_KEY, merged_head_sha=merged)
        assert reclaimed.reclaimed, reclaimed
        await mm5_back.stop()
        await mbp_agent.stop()
        await hub.stop()

    try:
        asyncio.run(scenario())
    finally:
        mm5.close()
        mbp.close()
        affinity.close()


def test_a_deferred_tool_call_suspends_and_its_approval_resumes_the_run(tmp_path: Path) -> None:
    node = Node(tmp_path / "node", real_worktree=True)
    affinity = WorkspaceAffinityStore(tmp_path / "affinity.db")
    hub = RunnerRelayHub(shared_token="t0k", affinity=affinity)
    policy = Policy({"Bash": "defer"})

    async def scenario() -> None:
        host, port = await hub.start()
        agent = RunnerRelayAgent(daemon=node.daemon, hub_url=f"ws://{host}:{port}/ws/runner", token="t0k")
        await agent.start()
        try:
            await agent.wait_connected()
            sde = RemoteSDEExecutor(runner=hub, executor_id="claude", project_key="hibernaut")
            asked = await sde.execute([event(plan(("Bash", CLEANUP)))], session(), Caps(policy))  # type: ignore[arg-type]
            assert isinstance(asked, Suspend), asked
            assert "deploy --now" in asked.prompt
            assert node.entries("ran") == []

            done = await sde.execute([answer(asked, True)], suspended(asked), Caps(policy))  # type: ignore[arg-type]
            assert isinstance(done, Emit) and done.status == "done", done
            assert "Branch: hb/issue-7" in done.messages[0] and done.messages[0].endswith("all done")
        finally:
            await agent.stop()
            await hub.stop()

    try:
        asyncio.run(scenario())
    finally:
        affinity.close()
    assert [e["args"] for e in node.entries("ran")] == [CLEANUP]
