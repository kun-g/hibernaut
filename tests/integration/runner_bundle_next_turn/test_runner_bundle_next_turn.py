# The second turn's bundle leaves out the first turn's commits once the control plane pushed them, even though the
# node already had them and had nothing to fast-forward: the pre-run sync refreshes the remote-tracking ref.
from __future__ import annotations

import subprocess
from pathlib import Path

from runner.worktree import bundle_task_commits, sync_task_branch


def _git(cwd: Path, *args: str) -> str:
    return subprocess.run(["git", "-c", "user.email=t@example.invalid", "-c", "user.name=t", *args], cwd=cwd,
                          check=True, capture_output=True, text=True).stdout.strip()


def _commit(repo: Path, name: str) -> str:
    (repo / name).write_text(name)
    _git(repo, "add", "-A")
    _git(repo, "commit", "-qm", name)
    return _git(repo, "rev-parse", "HEAD")


def test_commits_the_host_pushed_are_not_sent_again(tmp_path: Path) -> None:
    seed = tmp_path / "seed"
    seed.mkdir()
    _git(seed, "init", "-q", "-b", "main")
    _commit(seed, "base")
    origin = tmp_path / "origin.git"
    _git(tmp_path, "clone", "-q", "--bare", str(seed), str(origin))
    node, host = tmp_path / "node", tmp_path / "host"
    for clone in (node, host):
        _git(tmp_path, "-c", "maintenance.auto=false", "clone", "-q", str(origin), clone.name)
    _git(node, "checkout", "-qb", "hb/issue-1")

    first = _commit(node, "one")
    turn1 = tmp_path / "turn1.bundle"
    assert bundle_task_commits(node, turn1)
    _git(host, "fetch", "-q", str(turn1), "HEAD")
    _git(host, "push", "-q", "origin", "FETCH_HEAD:refs/heads/hb/issue-1")  # what this host's publish() does

    assert sync_task_branch(node, "hb/issue-1") is None
    assert _git(node, "rev-parse", "HEAD") == first
    second = _commit(node, "two")
    turn2 = tmp_path / "turn2.bundle"
    assert bundle_task_commits(node, turn2)
    verified = _git(node, "bundle", "verify", str(turn2))
    assert first in verified  # a prerequisite, not content
    _git(host, "fetch", "-q", str(turn2), "HEAD")
    assert _git(host, "rev-parse", "FETCH_HEAD") == second
    assert _git(host, "rev-list", "--count", "origin/hb/issue-1..FETCH_HEAD") == "1"
