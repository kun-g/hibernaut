from __future__ import annotations

import asyncio
import sys
from pathlib import Path

from runner.cli_drivers import TemplateCLIDriver
from runner.config import NamespacePolicy, ProjectCheckout, RunnerConfig
from runner.daemon import RunnerDaemon
from runner.orca_terminal import OrcaCLIDriver, OrcaTerminalSession
from runner.protocol import RunRequest
from tests.support.runner_writable_sde import SHELL_ONLY_VAR, FakeOrca, init_repo_with_remote


def test_orca_terminal_driver_runs_interactive_and_refuses_when_unavailable(tmp_path: Path) -> None:
    repo = tmp_path / "repo"
    init_repo_with_remote(repo)
    cfg = RunnerConfig(
        runner_id="my-mbp",
        max_concurrent=2,
        worktree_backend="git",
        interactive_surface="orca",
        readonly_only=False,
        namespaces={"hb": NamespacePolicy(namespace="hb", prefix="hb", allowed_callers=("hibernaut",))},
        projects={"hibernaut": ProjectCheckout(project_key="hibernaut", checkout_path=repo)},
        state_dir=tmp_path / "state",
        logs_dir=tmp_path / "logs",
    )
    py = sys.executable
    base_drv = TemplateCLIDriver(
        executor_id="sde",
        driver_kind="custom",
        command=py,
        args=(
            "-c",
            "import json, os; print(json.dumps({'summary': 'ran inside orca terminal', "
            f"'shell_env': {SHELL_ONLY_VAR!r} in os.environ}}))",
        ),
    )
    orca_drv = OrcaCLIDriver(base=base_drv, interactive_surface="orca")

    fake_orca = FakeOrca()
    daemon = RunnerDaemon(
        cfg,
        drivers={"sde": orca_drv},
        orca_terminal=OrcaTerminalSession(runner_id="my-mbp", logs_dir=tmp_path / "logs", orca=fake_orca, poll_interval=0.05),
    )

    async def _run() -> None:
        caps = await daemon.capabilities()
        assert caps.executors[0].interactive_surface == "orca"
        res = await daemon.run(
            RunRequest(
                run_id="run_orca_1",
                namespace="hb",
                project_key="hibernaut",
                owner_scope="proj:hb",
                work_key="gh#210",
                name_hint="issue-210",
                executor_id="sde",
                readonly=False,
                interactive=True,
                prompt="implement feature",
            ),
            caller_id="hibernaut",
        )
        assert res.status == "succeeded"
        # The CLI gets the run's allowlisted environment, not the Orca shell's.
        assert res.structured_output == {"summary": "ran inside orca terminal", "shell_env": False}
        assert fake_orca.created_titles == ["sde · gh#210"]
        assert fake_orca.created_worktrees[0].startswith("path:")
        await fake_orca.drain()

    asyncio.run(_run())
    daemon.close()

    # Never silently downgrade when Orca fails
    broken_daemon = RunnerDaemon(
        cfg,
        drivers={"sde": orca_drv},
        orca_terminal=OrcaTerminalSession(
            runner_id="my-mbp", logs_dir=tmp_path / "logs", orca=FakeOrca(fail_create=True), poll_interval=0.05
        ),
    )
    res_bad = asyncio.run(
        broken_daemon.run(
            RunRequest(
                run_id="run_orca_bad",
                namespace="hb",
                project_key="hibernaut",
                owner_scope="proj:hb",
                work_key="gh#211",
                executor_id="sde",
                readonly=False,
                interactive=True,
                prompt="should refuse",
            ),
            caller_id="hibernaut",
        )
    )
    assert res_bad.status == "refused"
    assert res_bad.error_kind == "config_error"
    broken_daemon.close()
