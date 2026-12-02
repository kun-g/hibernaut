# This host takes the node's pushed head into the task's local worktree: a fast-forward, a move when nothing of the
# task is here yet, a merge after the delivery step's own commits, and nothing on a conflict.
from __future__ import annotations

import subprocess
from pathlib import Path

import pytest

from agent_runtime.adapters.executor_cli.remote_dev import RemoteDevError, mirror


def _git(cwd: Path, *args: str) -> str:
    return subprocess.run(["git", "-c", "user.email=t@example.invalid", "-c", "user.name=t", *args], cwd=cwd,
                          check=True, capture_output=True, text=True).stdout.strip()


def _commit(repo: Path, name: str, content: str | None = None) -> str:
    (repo / name).write_text(content if content is not None else name)
    _git(repo, "add", "-A")
    _git(repo, "commit", "-qm", name)
    return _git(repo, "rev-parse", "HEAD")


def _world(tmp_path: Path) -> tuple[Path, Path, str]:
    seed = tmp_path / "seed"
    seed.mkdir()
    _git(seed, "init", "-q", "-b", "main")
    base = _commit(seed, "base")
    origin = tmp_path / "origin.git"
    _git(tmp_path, "clone", "-q", "--bare", str(seed), str(origin))
    node, host = tmp_path / "node", tmp_path / "host"
    for clone in (node, host):
        _git(tmp_path, "-c", "maintenance.auto=false", "clone", "-q", str(origin), clone.name)
        _git(clone, "checkout", "-qb", "hb/issue-1")
    return node, host, base


def _push(node: Path) -> str:
    _git(node, "push", "-q", "origin", "HEAD:refs/heads/hb/issue-1")
    return _git(node, "rev-parse", "HEAD")


def _mirror(host: Path, head: str, base: str) -> str:
    return mirror(host, remote="origin", branch="hb/issue-1", head=head, base=base, runner_id="mm5")


def test_fast_forward_then_nothing_new(tmp_path: Path) -> None:
    node, host, base = _world(tmp_path)
    _commit(node, "one")
    head = _push(node)
    assert _mirror(host, head, base).startswith("fast-forwarded")
    assert _git(host, "rev-parse", "HEAD") == head
    assert _mirror(host, head, base) == "up to date"


def test_a_node_on_an_older_base_moves_a_branch_with_no_task_commits(tmp_path: Path) -> None:
    node, host, _ = _world(tmp_path)
    newer = _commit(host, "main moved on")  # this host's base is ahead of the node's
    _commit(node, "one")
    head = _push(node)
    assert _mirror(host, head, newer).startswith("moved")
    assert _git(host, "rev-parse", "HEAD") == head


def test_delivery_commits_here_are_merged_with_the_node_work(tmp_path: Path) -> None:
    node, host, base = _world(tmp_path)
    _commit(node, "one")
    first = _push(node)
    _mirror(host, first, base)
    _commit(host, "VERSION", "1.1.0\n")
    _commit(node, "two")
    second = _push(node)
    assert _mirror(host, second, base).startswith("merged")
    assert (host / "two").exists() and (host / "VERSION").exists()
    assert _git(host, "merge-base", "--is-ancestor", second, "HEAD") == ""


def test_a_conflict_leaves_the_worktree_as_it_was(tmp_path: Path) -> None:
    node, host, base = _world(tmp_path)
    _commit(node, "one")
    first = _push(node)
    _mirror(host, first, base)
    mine = _commit(host, "same", "here\n")
    _commit(node, "same", "node\n")
    second = _push(node)
    with pytest.raises(RemoteDevError, match="cannot take in"):
        _mirror(host, second, base)
    assert _git(host, "rev-parse", "HEAD") == mine
    assert _git(host, "status", "--porcelain") == ""
