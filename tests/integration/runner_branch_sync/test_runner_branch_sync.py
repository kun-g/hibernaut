# Before a Run that returns a bundle the node fast-forwards to what this host pushed to the task branch (the delivery's
# commits); it never merges or forces, and reports a branch that diverged.
from __future__ import annotations

import subprocess
from pathlib import Path

from runner.worktree import sync_task_branch


def _git(cwd: Path, *args: str) -> str:
    return subprocess.run(["git", "-c", "user.email=t@example.invalid", "-c", "user.name=t", *args], cwd=cwd,
                          check=True, capture_output=True, text=True).stdout.strip()


def _commit(repo: Path, name: str) -> str:
    (repo / name).write_text(name)
    _git(repo, "add", "-A")
    _git(repo, "commit", "-qm", name)
    return _git(repo, "rev-parse", "HEAD")


def _setup(tmp_path: Path) -> tuple[Path, Path]:
    seed = tmp_path / "seed"
    seed.mkdir()
    _git(seed, "init", "-q", "-b", "main")
    _commit(seed, "base")
    origin = tmp_path / "origin.git"
    _git(tmp_path, "clone", "-q", "--bare", str(seed), str(origin))
    node, other = tmp_path / "node", tmp_path / "other"
    for clone in (node, other):
        _git(tmp_path, "-c", "maintenance.auto=false", "clone", "-q", str(origin), clone.name)
    _git(node, "checkout", "-qb", "hb/issue-1")
    return node, other


def test_no_remote_branch_and_a_branch_behind_this_node_need_nothing(tmp_path: Path) -> None:
    node, _ = _setup(tmp_path)
    assert sync_task_branch(node, "hb/issue-1") is None
    first = _commit(node, "one")
    _git(node, "push", "-q", "origin", "HEAD:refs/heads/hb/issue-1")
    _commit(node, "two")
    assert sync_task_branch(node, "hb/issue-1") is None
    assert _git(node, "rev-parse", "HEAD~1") == first


def test_commits_pushed_elsewhere_are_fast_forwarded(tmp_path: Path) -> None:
    node, other = _setup(tmp_path)
    _commit(node, "one")
    _git(node, "push", "-q", "origin", "HEAD:refs/heads/hb/issue-1")
    _git(other, "fetch", "-q", "origin")
    _git(other, "checkout", "-q", "-b", "hb/issue-1", "origin/hb/issue-1")
    delivered = _commit(other, "Set version")
    _git(other, "push", "-q", "origin", "HEAD:refs/heads/hb/issue-1")
    assert sync_task_branch(node, "hb/issue-1") is None
    assert _git(node, "rev-parse", "HEAD") == delivered


def test_a_diverged_branch_is_reported_and_left_alone(tmp_path: Path) -> None:
    node, other = _setup(tmp_path)
    _git(other, "checkout", "-qb", "hb/issue-1")
    _commit(other, "elsewhere")
    _git(other, "push", "-q", "origin", "HEAD:refs/heads/hb/issue-1")
    mine = _commit(node, "mine")
    problem = sync_task_branch(node, "hb/issue-1")
    assert problem is not None and "diverged" in problem
    assert _git(node, "rev-parse", "HEAD") == mine
