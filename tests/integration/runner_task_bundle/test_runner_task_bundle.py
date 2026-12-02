# After a Run the node bundles the commits no origin branch holds; a clone of origin takes the bundle in. With
# nothing new there is no bundle.
from __future__ import annotations

import subprocess
from pathlib import Path

from runner.worktree import bundle_task_commits


def _git(cwd: Path, *args: str) -> str:
    return subprocess.run(["git", "-c", "user.email=t@example.invalid", "-c", "user.name=t", *args], cwd=cwd,
                          check=True, capture_output=True, text=True).stdout.strip()


def _commit(repo: Path, name: str) -> str:
    (repo / name).write_text(name)
    _git(repo, "add", "-A")
    _git(repo, "commit", "-qm", name)
    return _git(repo, "rev-parse", "HEAD")


def test_the_bundle_holds_only_what_origin_lacks(tmp_path: Path) -> None:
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
    dest = tmp_path / "run.bundle"
    assert bundle_task_commits(node, dest) is False
    assert not dest.exists()

    _commit(node, "one")
    head = _commit(node, "two")
    assert bundle_task_commits(node, dest) is True
    listed = _git(node, "bundle", "list-heads", str(dest))
    assert listed == f"{head} HEAD"
    _git(host, "fetch", "-q", str(dest), "HEAD")
    assert _git(host, "rev-parse", "FETCH_HEAD") == head
    assert _git(host, "rev-list", "--count", "origin/main..FETCH_HEAD") == "2"
