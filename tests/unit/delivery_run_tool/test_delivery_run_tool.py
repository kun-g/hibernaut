# What run_tool (a delivery tool called by the developer session) holds beyond the steps' own gates: the session can
# commit at any time, so CI and the merge are for the PR head only while the branch is still there, open_pr pushes the
# very commit its checks ran on, a stop pending before a call holds, and a finished step leaves no wait to wake.
from __future__ import annotations

import contextlib
import json
import subprocess
from pathlib import Path
from typing import Any
from unittest.mock import Mock, patch

import pytest

from agent_runtime.adapters.delivery import (
    DeliveryConfig,
    DeliveryInterrupted,
    DeliveryRecord,
    DeliveryRequest,
    PRDelivery,
)
from agent_runtime.adapters.delivery.pr_delivery import _Problem  # pyright: ignore[reportPrivateUsage]
from agent_runtime.adapters.permissions import AutoModePermissionAdapter

HEAD = "a" * 40
LATER = "e" * 40
BASE = "b" * 40
KEY = "task:t"


class Store:
    def __init__(self) -> None:
        self.rows: dict[str, dict[str, Any]] = {}

    def get(self, key: str) -> dict[str, Any] | None:
        return self.rows.get(key)

    def save(self, key: str, row: dict[str, Any]) -> None:
        self.rows[key] = row


class Case:
    def __init__(self) -> None:
        self.store = Store()
        self.delivery = PRDelivery(DeliveryConfig(repo="o/demo", open_pr=True, auto_merge=True), self.store, env={})
        self.store.save(KEY, DeliveryRecord(
            state="pr_open", branch="hb/t", head_sha=HEAD, pushed_sha=HEAD, verified_sha=HEAD, ci_passed_sha=HEAD,
            base_sha=BASE, pr_number=7, pr_url="https://github.example/o/demo/pull/7", wait_id="req-1",
            wait_session="s1").to_dict())
        self.request = DeliveryRequest(work_key=KEY, workdir=Path("repo"), title="t", summary="s", test_evidence="e",
                                       change_kind="fix", rationale="r", review="pass", session_id="s1")
        self.local = HEAD
        self.gh = Mock(side_effect=self._gh)
        self.git = Mock(side_effect=self._git)

    def _gh(self, _cwd: Path, *args: str, check: bool = True) -> subprocess.CompletedProcess[str]:
        if args[:2] == ("pr", "view"):
            return subprocess.CompletedProcess([], 0, json.dumps({"state": "MERGED", "mergeCommit": {"oid": "c" * 40}}),
                                               "")
        return subprocess.CompletedProcess([], 0, "", "")

    def _git(self, _cwd: Path, *args: str, check: bool = True) -> subprocess.CompletedProcess[str]:
        if args == ("rev-parse", "HEAD"):
            return subprocess.CompletedProcess([], 0, self.local + "\n", "")
        return subprocess.CompletedProcess([], 0, "", "")

    def run(self, name: str, **kwargs: Any) -> str:
        status, _ = self.delivery.run_tool(name, self.request, permissions=AutoModePermissionAdapter(), **kwargs)
        return status

    def record(self) -> DeliveryRecord:
        return self.delivery.record(KEY)

    def merge_calls(self) -> list[tuple[Any, ...]]:
        return [c.args[1:] for c in self.gh.call_args_list if c.args[1:3] == ("pr", "merge")]


@pytest.fixture
def case() -> Any:
    c = Case()
    d = c.delivery
    with (patch.object(d, "_gh", c.gh), patch.object(d, "_git", c.git),
          patch.object(d, "_conflicting", return_value=False), patch.object(d, "_fetch_base", return_value=BASE),
          patch.object(d, "_merge_gates", return_value=True), patch.object(d, "_delete_remote_branch"),
          patch.object(d, "_repo_lock", return_value=contextlib.nullcontext()),
          patch.object(d, "_merge_method", return_value="squash")):
        yield c


def test_a_commit_after_the_pr_was_pushed_sends_wait_ci_and_merge_back_to_open_pr(case: Case) -> None:
    case.local = LATER
    for tool in ("wait_ci", "merge"):
        assert case.run(tool) == "moved"
        assert f"the branch is at {LATER[:12]}, past the PR head {HEAD[:12]}" in case.record().notes[-1]
    assert case.merge_calls() == []
    case.local = HEAD
    assert case.run("merge") == "merged"
    assert case.merge_calls() == [("pr", "merge", "7", "--squash", "--match-head-commit", HEAD)]


def test_a_stop_pending_before_the_call_holds_even_for_merge(case: Case) -> None:
    with pytest.raises(DeliveryInterrupted):
        case.run("merge", is_interrupted=lambda: True)
    assert case.merge_calls() == [] and case.record().state == "pr_open"


def test_a_merge_or_a_hold_leaves_no_wait_registered(case: Case) -> None:
    with patch.object(case.delivery, "_merge_gates", return_value=False):
        assert case.run("merge") == "held"
    assert case.record().wait_id == ""
    record = case.record()
    record.wait_id = "req-2"
    case.store.save(KEY, record.to_dict())
    assert case.run("merge") == "merged"
    assert case.record().wait_id == ""


def test_open_pr_pushes_the_checked_commit_and_nothing_once_the_branch_moved(case: Case) -> None:
    record = DeliveryRecord(branch="hb/t", head_sha=HEAD)
    case.delivery._push(case.request, record, exact=True)  # pyright: ignore[reportPrivateUsage]
    pushes = [c.args[1:] for c in case.git.call_args_list if c.args[1] == "push"]
    assert pushes == [("push", "--quiet", "origin", f"{HEAD}:refs/heads/hb/t")]
    case.local = LATER
    with pytest.raises(_Problem, match=r"the branch moved .* while the checks ran; nothing was pushed"):
        case.delivery._push(case.request, record, exact=True)  # pyright: ignore[reportPrivateUsage]
    assert len([c for c in case.git.call_args_list if c.args[1] == "push"]) == 1


def test_open_pr_pushes_nothing_the_passed_review_has_not_seen(case: Case) -> None:
    record = DeliveryRecord(branch="hb/t", head_sha=HEAD, base_sha=BASE)
    seen: list[str] = []

    def vet(base: str, commit: str) -> str:
        seen.append(f"{base} {commit}")
        return "calc.py differ from what the review passed"

    with pytest.raises(_Problem, match=r"changes the passed review has not seen \(calc.py"):
        case.delivery._push(case.request, record, exact=True, vet=vet)  # pyright: ignore[reportPrivateUsage]
    assert seen == [f"{BASE} {HEAD}"]
    assert [c for c in case.git.call_args_list if c.args[1] == "push"] == []
