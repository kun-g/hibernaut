# This host takes the node's pushed head into the task's local worktree: a fast-forward, a move when nothing of the
# task is here yet, a merge after the delivery step's own commits, and nothing on a conflict. Before a turn it sends
# its own commits up the same branch, never forced and never off hb/*.
from __future__ import annotations

import subprocess
from pathlib import Path

import pytest

from agent_runtime.adapters.executor_cli.remote_dev import RemoteDevError, mirror, publish


@pytest.fixture(autouse=True)
def _no_global_identity(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    # As on CI and on a fresh node: no git identity outside the repository.
    empty = tmp_path / "gitconfig"
    empty.write_text("")
    monkeypatch.setenv("GIT_CONFIG_GLOBAL", str(empty))
    monkeypatch.setenv("GIT_CONFIG_NOSYSTEM", "1")
    for name in ("GIT_AUTHOR_NAME", "GIT_AUTHOR_EMAIL", "GIT_COMMITTER_NAME", "GIT_COMMITTER_EMAIL", "GIT_CONFIG_COUNT"):
        monkeypatch.delenv(name, raising=False)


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
    # No identity anywhere: the merge commit names Hibernaut instead of failing.
    assert _git(host, "log", "-1", "--format=%cn <%ce>") == "hibernaut <hibernaut@localhost>"


def test_the_merge_commit_takes_the_repository_identity(tmp_path: Path) -> None:
    node, host, base = _world(tmp_path)
    subprocess.run(["git", "config", "user.name", "delivery-bot"], cwd=host, check=True)
    subprocess.run(["git", "config", "user.email", "bot@example.invalid"], cwd=host, check=True)
    _commit(node, "one")
    _mirror(host, _push(node), base)
    _commit(host, "VERSION", "1.1.0\n")
    _commit(node, "two")
    assert _mirror(host, _push(node), base).startswith("merged")
    assert _git(host, "log", "-1", "--format=%an <%ae>") == "delivery-bot <bot@example.invalid>"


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


def _publish(host: Path, base: str, branch: str = "hb/issue-1") -> str:
    return publish(host, remote="origin", branch=branch, base=base)


def test_publish_sends_only_commits_the_remote_branch_lacks(tmp_path: Path) -> None:
    _node, host, base = _world(tmp_path)
    assert _publish(host, base) == ""
    assert _git(tmp_path / "origin.git", "for-each-ref", "refs/heads/hb") == ""
    mine = _commit(host, "version")
    assert _publish(host, base).startswith("pushed hb/issue-1")
    assert _git(tmp_path / "origin.git", "rev-parse", "hb/issue-1") == mine
    assert _publish(host, base) == ""


def test_publish_leaves_a_branch_the_node_pushed_past_this_host(tmp_path: Path) -> None:
    node, host, base = _world(tmp_path)
    mine = _commit(host, "version")
    _publish(host, base)
    _git(node, "pull", "-q", "--ff-only", "origin", "hb/issue-1")
    _commit(node, "work")
    ahead = _push(node)
    # The node's result never arrived; the next turn's result takes its push in.
    assert _publish(host, base) == ""
    assert _git(host, "rev-parse", "HEAD") == mine
    assert _git(tmp_path / "origin.git", "rev-parse", "hb/issue-1") == ahead


def test_publish_refuses_a_diverged_branch_and_a_branch_off_hb(tmp_path: Path) -> None:
    node, host, base = _world(tmp_path)
    _commit(node, "work")
    pushed = _push(node)
    _commit(host, "version")
    with pytest.raises(RemoteDevError, match="lacks; not pushed"):
        _publish(host, base)
    assert _git(tmp_path / "origin.git", "rev-parse", "hb/issue-1") == pushed
    with pytest.raises(RemoteDevError, match="not an hb/"):
        _publish(host, base, branch="main")
