# A Run that asks for its commits back as a bundle only goes to a node that says it returns one; an older node is
# never offered it (it would run the turn and send nothing back).
from __future__ import annotations

from pathlib import Path

import pytest

from runner.protocol import ExecutorCapability, RunnerCapabilities, RunRequest, SlotSnapshot
from runner.registry import NodeRegistry, NoEligibleRunnerError, RunnerRouter, WorkspaceAffinityStore


def _caps(runner_id: str, *, returns_bundle: bool) -> RunnerCapabilities:
    return RunnerCapabilities(
        runner_id=runner_id, namespaces=("hb",), projects=("demo",), worktree_backend="git", interactive_surface="none",
        executors=(ExecutorCapability(executor_id="sde", driver="claude", supports_resume=True,
                                      supports_stream_json=True, tool_authorization=True),),
        slots=SlotSnapshot(max_concurrent=2, active_runs=0, available=2), returns_bundle=returns_bundle,
    )


def _request(**metadata: object) -> RunRequest:
    return RunRequest(run_id="run_1", namespace="hb", project_key="demo", owner_scope="proj:demo", work_key="gh#7",
                      executor_id="sde", readonly=False, interactive=False, prompt="work", authorize_tools=True,
                      metadata=dict(metadata))


def test_only_a_node_that_returns_bundles_gets_a_bundle_run(tmp_path: Path) -> None:
    registry = NodeRegistry()
    registry.register("old", registry.next_epoch("old"), _caps("old", returns_bundle=False))
    affinity = WorkspaceAffinityStore(tmp_path / "affinity.db")
    try:
        router = RunnerRouter(registry, affinity)
        with pytest.raises(NoEligibleRunnerError):
            router.select_node(_request(return_bundle=True, track_branch="hb/issue-7"))
        assert router.select_node(_request()) == "old"

        registry.register("new", registry.next_epoch("new"), _caps("new", returns_bundle=True))
        assert router.select_node(_request(return_bundle=True, track_branch="hb/issue-7")) == "new"
        assert RunnerCapabilities.from_dict(_caps("new", returns_bundle=True).to_dict()).returns_bundle
        assert "returns_bundle" not in _caps("old", returns_bundle=False).to_dict()
    finally:
        affinity.close()
