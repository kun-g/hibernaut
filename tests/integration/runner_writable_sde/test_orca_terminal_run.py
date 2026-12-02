from __future__ import annotations

import asyncio
import json
import os
import subprocess
import sys
import time
from pathlib import Path
from typing import Any

import pytest

from runner.cli_drivers import TemplateCLIDriver
from runner.config import NamespacePolicy, ProjectCheckout, RunnerConfig
from runner.daemon import RunnerDaemon
from runner import orca_terminal
from runner.orca_terminal import OrcaCLIDriver, OrcaTerminalSession, SubprocessOrcaRunner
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


def _session(tmp_path: Path, orca: FakeOrca) -> OrcaTerminalSession:
    return OrcaTerminalSession(
        runner_id="my-mbp", logs_dir=tmp_path / "logs", orca=orca, poll_interval=0.01, liveness_interval=0.05
    )


def _execute(session: OrcaTerminalSession, tmp_path: Path, argv: list[str], **kw: Any) -> Any:
    return asyncio.run(
        session.execute(
            run_id="run_x",
            title="sde · t",
            argv=argv,
            cwd=tmp_path,
            env={"PATH": os.environ["PATH"]},
            stdin_text=None,
            timeout_seconds=kw.pop("timeout_seconds", 20.0),
            cancel_event=asyncio.Event(),
            **kw,
        )
    )


def test_a_long_stream_still_hands_over_its_final_result_line(tmp_path: Path) -> None:
    script = (
        "import json\n"
        "for i in range(4000): print(json.dumps({'type': 'assistant', 'pad': 'x' * 100}))\n"
        "print(json.dumps({'type': 'result', 'result': 'final reply'}))\n"
    )
    lines: list[str] = []
    out = _execute(_session(tmp_path, FakeOrca()), tmp_path, [sys.executable, "-c", script], on_stdout_line=lines.append)
    assert out.status == "succeeded"
    assert len(out.stdout_excerpt.encode()) < 4000 * 100
    assert '"final reply"' not in out.stdout_excerpt
    assert lines[-1] == json.dumps({"type": "result", "result": "final reply"})


def test_a_terminal_that_disappears_fails_the_run_and_is_closed(tmp_path: Path) -> None:
    orca = FakeOrca(run_command=False, listing="absent")
    out = _execute(_session(tmp_path, orca), tmp_path, [sys.executable, "-c", "pass"])
    assert out.status == "failed"
    assert orca.closed_handles == ["term_01"]


def test_an_unanswered_listing_is_not_taken_for_a_gone_terminal(tmp_path: Path) -> None:
    orca = FakeOrca(run_command=False, listing="error")
    out = _execute(_session(tmp_path, orca), tmp_path, [sys.executable, "-c", "pass"], timeout_seconds=0.5)
    assert orca.list_calls >= 2
    assert out.status == "timed_out"
    assert orca.closed_handles == ["term_01"]


def test_a_stuck_orca_call_is_cut_off(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    fake = bin_dir / "orca"
    fake.write_text("#!/bin/sh\nexec sleep 30\n", encoding="utf-8")
    fake.chmod(0o755)
    monkeypatch.setenv("PATH", f"{bin_dir}{os.pathsep}{os.environ['PATH']}")
    monkeypatch.setattr(orca_terminal, "_ORCA_CALL_TIMEOUT_S", 0.5)
    started = time.monotonic()
    rc, _, err = asyncio.run(SubprocessOrcaRunner().run(("terminal", "list"), cwd=tmp_path))
    assert rc == 124 and "did not answer" in err
    assert time.monotonic() - started < 10


def test_an_interactive_run_replies_with_the_final_result_of_a_long_stream(tmp_path: Path) -> None:
    repo = tmp_path / "repo"
    init_repo_with_remote(repo)
    cfg = RunnerConfig(
        runner_id="my-mbp",
        max_concurrent=1,
        worktree_backend="git",
        interactive_surface="orca",
        readonly_only=False,
        namespaces={"hb": NamespacePolicy(namespace="hb", prefix="hb", allowed_callers=("hibernaut",))},
        projects={"hibernaut": ProjectCheckout(project_key="hibernaut", checkout_path=repo)},
        state_dir=tmp_path / "state",
        logs_dir=tmp_path / "logs",
    )
    script = (
        "import json\n"
        "for i in range(4000): print(json.dumps({'type': 'assistant', 'pad': 'x' * 100}))\n"
        "print(json.dumps({'type': 'result', 'result': 'final reply'}))\n"
    )
    driver = OrcaCLIDriver(
        base=TemplateCLIDriver(
            executor_id="sde", driver_kind="custom", command=sys.executable, args=("-c", script),
            supports_stream_json=True,
        ),
    )
    daemon = RunnerDaemon(cfg, drivers={"sde": driver}, orca_terminal=_session(tmp_path, FakeOrca()))
    res = asyncio.run(
        daemon.run(
            RunRequest(
                run_id="run_long", namespace="hb", project_key="hibernaut", owner_scope="proj:hb",
                work_key="gh#212", executor_id="sde", readonly=False, interactive=True, prompt="go",
            ),
            caller_id="hibernaut",
        )
    )
    daemon.close()
    assert res.status == "succeeded"
    assert res.final_text == "final reply"


_TREE_SCRIPT = (
    "import os, subprocess, sys, time\n"
    "child = subprocess.Popen(['sleep', '60'])\n"
    "open(sys.argv[1], 'w').write(f'{os.getpid()} {child.pid}')\n"
    "time.sleep(60)\n"
)


def _pids(path: Path) -> list[int]:
    for _ in range(200):
        if path.exists() and path.read_text().strip():
            return [int(p) for p in path.read_text().split()]
        time.sleep(0.05)
    raise AssertionError("the CLI never started")


def _alive(pid: int) -> bool:
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    return True


def test_a_timed_out_run_ends_the_whole_cli_group_before_it_returns(tmp_path: Path) -> None:
    pid_file = tmp_path / "pids"
    orca = FakeOrca()
    out = _execute(
        _session(tmp_path, orca), tmp_path, [sys.executable, "-c", _TREE_SCRIPT, str(pid_file)], timeout_seconds=1.5
    )
    assert out.status == "timed_out"
    assert orca.closed_handles == ["term_01"]
    # The CLI is the wrapper's child, so it is reaped; its own child was re-parented and killed.
    assert not any(_alive(pid) for pid in _pids(pid_file))


def test_the_runner_ends_the_group_itself_when_the_wrapper_was_killed(tmp_path: Path) -> None:
    pid_file = tmp_path / "pids"
    orca = FakeOrca()
    session = OrcaTerminalSession(
        runner_id="my-mbp", logs_dir=tmp_path / "logs", orca=orca, poll_interval=0.01, liveness_interval=60,
        stop_grace=0.5,
    )

    async def _run() -> Any:
        task = asyncio.create_task(
            session.execute(
                run_id="run_k", title="t", argv=[sys.executable, "-c", _TREE_SCRIPT, str(pid_file)], cwd=tmp_path,
                env={"PATH": os.environ["PATH"]}, stdin_text=None, timeout_seconds=3.0, cancel_event=asyncio.Event(),
            )
        )
        await asyncio.to_thread(_pids, pid_file)
        wrapper = orca._procs[0]  # pyright: ignore[reportPrivateUsage]
        wrapper.kill()
        await wrapper.wait()
        return await task

    out = asyncio.run(_run())
    assert out.status == "timed_out"
    cli, grandchild = _pids(pid_file)
    for _ in range(100):
        if not _alive(grandchild):
            break
        time.sleep(0.05)
    assert not _alive(grandchild)
    assert not _alive(cli) or _is_zombie(cli)


def _is_zombie(pid: int) -> bool:
    state = subprocess.run(["ps", "-o", "stat=", "-p", str(pid)], capture_output=True, text=True).stdout.strip()
    return state.startswith("Z") or not state
