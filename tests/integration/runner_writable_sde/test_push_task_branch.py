from __future__ import annotations

import subprocess
from pathlib import Path

import pytest

from runner.worktree import WorkspaceIsolationError, push_task_branch
from tests.support.runner_writable_sde import init_repo_with_remote


def test_push_task_branch_guards_main_and_dirty_tree(tmp_path: Path) -> None:
    repo = tmp_path / "repo"
    bare = init_repo_with_remote(repo)

    with pytest.raises(WorkspaceIsolationError):
        push_task_branch(repo, "main", allowed_prefix="hb/")

    subprocess.run(["git", "checkout", "-b", "hb/issue-9"], cwd=repo, check=True, capture_output=True)
    (repo / "a.txt").write_text("uncommitted", encoding="utf-8")
    with pytest.raises(WorkspaceIsolationError):
        push_task_branch(repo, "hb/issue-9", allowed_prefix="hb/")

    subprocess.run(["git", "add", "a.txt"], cwd=repo, check=True)
    subprocess.run(["git", "commit", "-m", "work"], cwd=repo, check=True, capture_output=True)
    out = push_task_branch(repo, "hb/issue-9", allowed_prefix="hb/")
    assert out.returncode == 0
    refs = subprocess.run(["git", "branch", "-a"], cwd=bare, check=True, capture_output=True, text=True).stdout
    assert "hb/issue-9" in refs
