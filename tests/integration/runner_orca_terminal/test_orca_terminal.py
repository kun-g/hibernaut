# An interactive Run on a writable node runs its CLI in a visible Orca terminal of the Run's worktree, never headless.
from __future__ import annotations

import asyncio
import hashlib
import json
import sys
from pathlib import Path
from typing import Any

import pytest

from runner import orca_terminal
from runner.protocol import InterruptRequest, RunResult
from tests.support.writable_sde import (
    COMMIT_SCRIPT,
    SLOW_SCRIPT,
    FakeOrca,
    init_git_repo,
    sde_request,
    until,
    writable_daemon,
)


def _run(tmp_path: Path, orca: FakeOrca, script: str = COMMIT_SCRIPT, **request: object) -> RunResult:
    repo = tmp_path / "repo"
    init_git_repo(repo)
    daemon = writable_daemon(tmp_path, "my-mbp", repo, orca=orca, script=script)
    try:
        return asyncio.run(daemon.run(sde_request(interactive=True, **request), caller_id="hibernaut"))
    finally:
        daemon.close()


def test_the_cli_runs_in_a_terminal_of_its_worktree_with_the_nodes_filtered_environment(tmp_path: Path) -> None:
    orca = FakeOrca()
    result = _run(tmp_path, orca)

    assert result.status == "succeeded", result.error_summary
    assert result.structured_output is not None and result.structured_output["summary"] == "implemented feature.py"
    assert result.structured_output["prompt"] == "implement feature"
    # The terminal's shell had the variable; the CLI gets the node's allowlisted environment only.
    assert result.structured_output["secret"] is None
    (create,) = orca.called("create")
    assert result.worktree_ref is not None
    workdir = create[create.index("--worktree") + 1]
    assert workdir.startswith("path:") and Path(workdir.removeprefix("path:")).name.startswith("hb-")
    assert create[create.index("--title") + 1] == "sde · gh#210"
    # Orca keeps the tab of a command that ended: the node closes it.
    assert orca.called("close") == [("terminal", "close", "--terminal", "term-1")]
    assert result.log_ref is not None
    log = Path(result.log_ref.path)
    assert log.parent.parent == tmp_path / "logs-my-mbp"
    assert hashlib.sha256(log.read_bytes()).hexdigest() == result.log_ref.sha256
    assert json.loads(log.read_text().splitlines()[0])["summary"] == "implemented feature.py"


def test_an_orca_that_will_not_open_the_terminal_refuses_the_run(tmp_path: Path) -> None:
    orca = FakeOrca(fail_create=True)
    result = _run(tmp_path, orca)

    assert (result.status, result.error_kind) == ("refused", "config_error")
    assert "orca daemon not running" in (result.error_summary or "")
    assert not list(tmp_path.glob("logs-my-mbp/*/*.log")), "nothing ran headless instead"


def test_a_terminal_already_gone_after_create_refuses_the_run(tmp_path: Path) -> None:
    orca = FakeOrca(torn_down=True)
    result = _run(tmp_path, orca)

    assert (result.status, result.error_kind) == ("refused", "config_error")
    assert "not listed" in (result.error_summary or "")
    assert orca.called("list") and orca.called("close")
    assert not list(tmp_path.glob("logs-my-mbp/*/*.log")), "nothing ran headless instead"


def test_a_terminal_that_goes_away_under_the_cli_fails_the_run(tmp_path: Path) -> None:
    orca = FakeOrca(vanish=True)
    result = _run(tmp_path, orca, script=SLOW_SCRIPT)

    assert result.status == "failed"
    assert "closed before the CLI exited" in (result.error_summary or "")
    assert orca.called("close")


def test_an_interrupt_closes_the_terminal_and_its_cli(tmp_path: Path) -> None:
    repo = tmp_path / "repo"
    init_git_repo(repo)
    orca = FakeOrca()
    daemon = writable_daemon(tmp_path, "my-mbp", repo, orca=orca, script=SLOW_SCRIPT)

    async def scenario() -> RunResult:
        run = asyncio.create_task(daemon.run(sde_request(interactive=True), caller_id="hibernaut"))
        await until(lambda: orca.procs)
        accepted = await daemon.interrupt(InterruptRequest(run_id="run_1", reason="new_event"), caller_id="hibernaut")
        assert accepted.accepted
        return await asyncio.wait_for(run, 10)

    try:
        result = asyncio.run(scenario())
    finally:
        daemon.close()
    assert result.status == "interrupted"
    assert orca.called("close") and all(p.returncode is not None for p in orca.procs.values())


def test_orca_commands_run_in_a_session_of_their_own(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    # The orca CLI ending must not signal anything of the node's session; it gets the node's filtered environment.
    seen: list[dict[str, Any]] = []

    async def fake_exec(*args: Any, **kwargs: Any) -> Any:
        seen.append(kwargs)
        return await real_exec(sys.executable, "-c", "print('{}')", **kwargs)

    real_exec = asyncio.create_subprocess_exec
    monkeypatch.setattr(orca_terminal.shutil, "which", lambda _: "/usr/local/bin/orca")
    monkeypatch.setattr(orca_terminal.asyncio, "create_subprocess_exec", fake_exec)
    monkeypatch.setenv("HB_NODE_SECRET", "x")
    rc, out, _ = asyncio.run(orca_terminal.SubprocessOrcaRunner().run(("terminal", "list"), cwd=tmp_path))

    assert (rc, out.strip()) == (0, "{}")
    (kwargs,) = seen
    assert kwargs["start_new_session"] is True
    assert "HB_NODE_SECRET" not in kwargs["env"]
