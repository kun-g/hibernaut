# A node in pull mode moves its own clean checkout to the commit the control host runs, by fast-forward along
# origin/main only and never past it; in restart mode it only notices that someone else moved the checkout.
from __future__ import annotations

import subprocess
from pathlib import Path

import pytest

from agent_runtime.app.node_update import CheckoutFollower, commits_behind


def git(cwd: Path, *args: str) -> str:
    done = subprocess.run(["git", "-c", "user.email=t@example.invalid", "-c", "user.name=t", "-c",
                           "maintenance.auto=false", *args], cwd=cwd, check=True, capture_output=True, text=True)
    return done.stdout.strip()


def commit(repo: Path, text: str) -> str:
    (repo / "f.txt").write_text(text)
    git(repo, "add", "f.txt")
    git(repo, "commit", "-qm", text)
    return git(repo, "rev-parse", "HEAD")


@pytest.fixture
def repos(tmp_path: Path) -> tuple[Path, Path, str]:
    # (origin, a detached clone at origin's first commit, that commit)
    origin = tmp_path / "origin"
    origin.mkdir()
    git(origin, "init", "-q", "-b", "main")
    git(origin, "config", "maintenance.auto", "false")
    first = commit(origin, "one")
    node = tmp_path / "node"
    git(tmp_path, "clone", "-q", str(origin), str(node))
    git(node, "config", "maintenance.auto", "false")
    git(node, "checkout", "-q", "--detach", first)
    return origin, node, first


def test_pull_goes_to_the_host_commit_not_past_it(repos: tuple[Path, Path, str]) -> None:
    origin, node, first = repos
    follower = CheckoutFollower(node, "pull")
    second = commit(origin, "two")
    commit(origin, "three")  # on main, but the host has not moved to it yet
    assert follower.target(first, first) is None
    assert follower.target(first, None) is None  # a host that says nothing is not followed
    assert follower.target(first, second) == second
    assert git(node, "rev-parse", "HEAD") == first  # nothing moves before the node is idle
    follower.apply(second)
    assert git(node, "rev-parse", "HEAD") == second
    assert commits_behind(node, first, second) == 1
    assert commits_behind(node, second, second) == 0
    assert commits_behind(node, "f" * 40, second) is None


def test_pull_leaves_local_changes_and_commits_off_main(repos: tuple[Path, Path, str]) -> None:
    origin, node, first = repos
    follower = CheckoutFollower(node, "pull")
    second = commit(origin, "two")
    (node / "f.txt").write_text("edited here")
    assert follower.target(first, second) is None
    git(node, "checkout", "--", "f.txt")
    git(origin, "checkout", "-q", "-b", "side", first)
    side = commit(origin, "side")
    git(origin, "checkout", "-q", "main")
    assert follower.target(first, side) is None


def test_restart_mode_follows_a_checkout_moved_by_someone_else(repos: tuple[Path, Path, str]) -> None:
    origin, node, first = repos
    follower = CheckoutFollower(node, "restart")
    second = commit(origin, "two")
    assert follower.target(first, second) is None  # it never fetches or moves the checkout itself
    git(node, "fetch", "-q", "origin")
    git(node, "checkout", "-q", "--detach", second)
    assert follower.target(first, None) == second
    follower.apply(second)
    assert git(node, "rev-parse", "HEAD") == second


def test_head_commit_reads_loose_packed_detached_and_worktree_heads(repos: tuple[Path, Path, str]) -> None:
    from agent_runtime.app.node_update import head_commit

    origin, node, first = repos
    assert head_commit(node) == first  # detached
    assert head_commit(origin) == first  # loose branch ref
    git(origin, "pack-refs", "--all")
    assert head_commit(origin) == first  # packed
    wt = origin.parent / "wt"
    git(origin, "worktree", "add", "-q", "-b", "side", str(wt))
    second = commit(wt, "two")
    assert head_commit(wt) == second
    assert head_commit(origin.parent) is None
