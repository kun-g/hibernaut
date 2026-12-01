"""deploy/linux/bin/workspace-pull: fast-forwards a clean main, and fails (exit 1, reason on stderr) otherwise."""
import os
import subprocess
from pathlib import Path

import pytest

SCRIPT = Path(__file__).resolve().parents[3] / "deploy" / "linux" / "bin" / "workspace-pull"
IDENTITY = {"GIT_AUTHOR_NAME": "t", "GIT_AUTHOR_EMAIL": "t@example.invalid",
            "GIT_COMMITTER_NAME": "t", "GIT_COMMITTER_EMAIL": "t@example.invalid"}


def git(cwd: Path, *args: str) -> str:
    return subprocess.run(["git", *args], cwd=cwd, env={**os.environ, **IDENTITY}, check=True, capture_output=True,
                          text=True).stdout.strip()


@pytest.fixture
def repos(tmp_path: Path) -> tuple[Path, Path]:
    origin, upstream, ws = tmp_path / "origin.git", tmp_path / "upstream", tmp_path / "workspace"
    git(tmp_path, "init", "-q", "--bare", "-b", "main", str(origin))
    git(tmp_path, "clone", "-q", str(origin), str(upstream))
    (upstream / "a.txt").write_text("1\n")
    git(upstream, "add", "a.txt")
    git(upstream, "commit", "-q", "-m", "one")
    git(upstream, "push", "-q", "origin", "main")
    git(tmp_path, "clone", "-q", str(origin), str(ws))
    (upstream / "a.txt").write_text("2\n")
    git(upstream, "commit", "-q", "-am", "two")
    git(upstream, "push", "-q", "origin", "main")
    return upstream, ws


def pull(ws: Path) -> subprocess.CompletedProcess[str]:
    return subprocess.run([str(SCRIPT)], env={**os.environ, "HIBERNAUT_WORKSPACE": str(ws)}, capture_output=True,
                          text=True)


def test_a_clean_main_is_fast_forwarded(repos) -> None:
    upstream, ws = repos
    done = pull(ws)
    assert done.returncode == 0, done.stderr
    assert git(ws, "rev-parse", "HEAD") == git(upstream, "rev-parse", "HEAD")


def test_local_edits_fail_and_say_which(repos) -> None:
    _upstream, ws = repos
    (ws / "a.txt").write_text("local\n")
    done = pull(ws)
    assert done.returncode == 1
    assert "tracked files changed locally" in done.stderr and "a.txt" in done.stderr


def test_another_branch_fails(repos) -> None:
    _upstream, ws = repos
    git(ws, "switch", "-q", "-c", "side")
    done = pull(ws)
    assert done.returncode == 1 and "on side, not main" in done.stderr


def test_a_diverged_main_fails(repos) -> None:
    _upstream, ws = repos
    (ws / "b.txt").write_text("local commit\n")
    git(ws, "add", "b.txt")
    git(ws, "commit", "-q", "-m", "local")
    done = pull(ws)
    assert done.returncode == 1 and "not a fast-forward" in done.stderr


def test_a_missing_checkout_fails(tmp_path) -> None:
    done = pull(tmp_path / "absent")
    assert done.returncode == 1 and "no workspace checkout" in done.stderr


def test_status_file_records_each_outcome_for_the_dashboard(repos, tmp_path) -> None:
    upstream, ws = repos
    status = tmp_path / "state" / "workspace-pull.status"
    env = {**os.environ, "HIBERNAUT_WORKSPACE": str(ws), "HIBERNAUT_WORKSPACE_PULL_STATUS": str(status)}

    done = subprocess.run([str(SCRIPT)], env=env, capture_output=True, text=True)
    assert done.returncode == 0, done.stderr
    assert status.read_text().split() == ["ok", git(upstream, "rev-parse", "--short", "HEAD")]

    (ws / "a.txt").write_text("local\n")
    done = subprocess.run([str(SCRIPT)], env=env, capture_output=True, text=True)
    assert done.returncode == 1
    assert status.read_text().startswith("fail tracked files changed locally")
    assert not list(status.parent.glob("*.tmp*"))
