from __future__ import annotations

from pathlib import Path

import pytest

from runner.protocol import (
    ExecutorCapability,
    RunRequest,
    RunnerCapabilities,
    SlotSnapshot,
)
from runner.registry import NoEligibleRunnerError, NodeRegistry, RunnerRouter, WorkspaceAffinityStore


def test_router_separates_autonomous_and_cli_executors(tmp_path: Path) -> None:
    reg = NodeRegistry()
    aff = WorkspaceAffinityStore(tmp_path / "aff.db")
    try:
        reg.register(
            "cli-node",
            1,
            RunnerCapabilities(
                runner_id="cli-node",
                namespaces=("hb",),
                projects=("demo",),
                worktree_backend="git",
                interactive_surface="none",
                executors=(
                    ExecutorCapability(
                        executor_id="sde",
                        driver="claude",
                        supports_resume=True,
                        supports_stream_json=True,
                        tool_authorization=True,
                        autonomous=False,
                    ),
                ),
                slots=SlotSnapshot(max_concurrent=2, active_runs=0, available=2),
            ),
        )
        reg.register(
            "auto-node",
            1,
            RunnerCapabilities(
                runner_id="auto-node",
                namespaces=("hb",),
                projects=("demo",),
                worktree_backend="orca",
                interactive_surface="orca",
                executors=(
                    ExecutorCapability(
                        executor_id="sde",
                        driver="custom",
                        supports_resume=True,
                        supports_stream_json=False,
                        interactive_surface="orca",
                        tool_authorization=True,
                        autonomous=True,
                    ),
                ),
                slots=SlotSnapshot(max_concurrent=1, active_runs=0, available=1),
            ),
        )
        router = RunnerRouter(reg, aff)

        auto_req = RunRequest(
            run_id="run_a1",
            namespace="hb",
            project_key="demo",
            owner_scope="demo:main",
            work_key="demo:main:w1",
            executor_id="sde",
            readonly=False,
            prompt="p",
            authorize_tools=True,
            autonomous=True,
        )
        assert router.select_node(auto_req) == "auto-node"

        cli_req = RunRequest(
            run_id="run_c1",
            namespace="hb",
            project_key="demo",
            owner_scope="demo:main",
            work_key="demo:main:w2",
            executor_id="sde",
            readonly=False,
            prompt="p",
            authorize_tools=True,
            autonomous=False,
        )
        assert router.select_node(cli_req) == "cli-node"

        reg.mark_offline("auto-node", 1)
        with pytest.raises(NoEligibleRunnerError):
            router.select_node(auto_req)
    finally:
        aff.close()
