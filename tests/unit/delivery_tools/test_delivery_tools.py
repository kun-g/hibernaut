# The delivery steps as tools (open_pr, wait_ci, merge): each holds its own gates, so a call out of order or without
# the grant does nothing. merge needs the project's grant, a passing review, CI passed on the confirmed PR head and the
# permission table's tier; open_pr needs the project's grant and its tier.
from __future__ import annotations

import contextlib
import dataclasses
import json
import subprocess
from pathlib import Path
from typing import Any
from unittest.mock import Mock, patch

import pytest

from agent_runtime.adapters.delivery import DeliveryConfig, DeliveryRecord, DeliveryRequest, PRDelivery
from agent_runtime.app.config import parse_config
from agent_runtime.app.main import permission_scope
from agent_runtime.core.ports import PermissionPort

HEAD = "a" * 40
BASE = "b" * 40


@dataclasses.dataclass
class Tools:
    delivery: PRDelivery
    gh: Mock
    git: Mock
    record: DeliveryRecord
    request: DeliveryRequest
    # What gh pr checks reports.
    checks: list[dict[str, str]]

    def merge(self, gate: PermissionPort, *, review: str = "pass", approved: frozenset[str] = frozenset()) -> str:
        return self.delivery.merge(dataclasses.replace(self.request, review=review), self.record, permissions=gate,
                                   approved=approved)

    def merge_calls(self) -> list[tuple[Any, ...]]:
        return [c.args[1:] for c in self.gh.call_args_list if c.args[1:3] == ("pr", "merge")]


def gate(tier: str | None, tool: str = "delivery.merge") -> PermissionPort:
    # The gate an sde agent of project demo gets, with the role's table putting the tool in the given tier.
    project: dict[str, Any] = {"repo": "o/demo", "checkout": "/tmp", "inbox_id": "proj:demo"}
    if tier is not None:
        project["permissions"] = {"roles": {"sde": {tier: [tool]}}}
    cfg = parse_config({"executors": {"sde": {"role": "sde"}, "code-reviewer": {"role": "code-reviewer"}},
                       "projects": {"demo": project}})
    return permission_scope(cfg)("proj:demo", "sde")


@pytest.fixture
def tools(request: pytest.FixtureRequest) -> Any:
    grants = getattr(request, "param", {"open_pr": True, "auto_merge": True})
    delivery = PRDelivery(DeliveryConfig(repo="o/demo", **grants), Mock(), env={})
    record = DeliveryRecord(state="pr_open", branch="hb/t", head_sha=HEAD, pushed_sha=HEAD, verified_sha=HEAD,
                            base_sha=BASE, pr_number=7, pr_url="https://github.example/o/demo/pull/7")
    checks = [{"name": "gates", "bucket": "pass"}]
    req = DeliveryRequest(work_key="task:t", workdir=Path("repo"), title="t", summary="s", test_evidence="e",
                              change_kind="fix", rationale="r", review="pass")

    def gh(_cwd: Path, *args: str, check: bool = True) -> subprocess.CompletedProcess[str]:
        if args[:2] == ("pr", "view"):
            return subprocess.CompletedProcess([], 0, json.dumps({"state": "MERGED", "mergeCommit": {"oid": "c" * 40}}), "")
        if args[:2] == ("pr", "checks"):
            return subprocess.CompletedProcess([], 0, json.dumps(checks), "")
        return subprocess.CompletedProcess([], 0, "", "")

    with (patch.object(delivery, "_gh", side_effect=gh) as gh_mock,
          patch.object(delivery, "_git", side_effect=AssertionError("unexpected git call")) as git_mock,
          patch.object(delivery, "_conflicting", return_value=False),
          patch.object(delivery, "_merge_method", return_value="squash"),
          patch.object(delivery, "_fetch_base", return_value=BASE),
          patch.object(delivery, "_repo_lock", return_value=contextlib.nullcontext())):
        yield Tools(delivery, gh_mock, git_mock, record, req, checks)


def test_merge_refuses_without_a_passing_review(tools: Tools) -> None:
    for review in ("off", "pending"):
        tools.record.ci_passed_sha = HEAD
        assert tools.merge(gate("allow"), review=review) == "held"
        assert tools.record.merge_hold == "review"
    assert tools.merge_calls() == [] and tools.record.state == "pr_open"


def test_merge_refuses_until_ci_passed_on_this_very_head(tools: Tools) -> None:
    assert tools.merge(gate("allow")) == "held"
    assert (tools.record.merge_hold, tools.merge_calls()) == ("ci", [])
    # CI that passed on an earlier head does not count for the head the PR has now.
    tools.record.ci_passed_sha = "d" * 40
    assert tools.merge(gate("allow")) == "held" and tools.merge_calls() == []
    assert tools.delivery.wait_ci(tools.request, tools.record) == "passed"
    assert tools.record.ci_passed_sha == HEAD
    assert tools.merge(gate("allow")) == "merged"
    assert tools.merge_calls() == [("pr", "merge", "7", "--squash", "--match-head-commit", HEAD)]
    assert (tools.record.state, tools.record.merge_sha) == ("merged", "c" * 40)


def test_the_permission_table_tier_of_the_role_holds_the_merge(tools: Tools) -> None:
    tools.record.ci_passed_sha = HEAD
    for tier, ask in (("person", "person"), ("steward", "steward")):
        tools.record.approval = tools.record.approval_ask = ""
        assert tools.merge(gate(tier)) == "held"
        assert (tools.record.approval, tools.record.approval_ask) == ("delivery.merge", ask)
    assert tools.merge(gate("block")) == "held"
    assert "delivery.merge blocked" in tools.record.notes[-1]
    # An approval answers the wait, never a block.
    assert tools.merge(gate("block"), approved=frozenset({"delivery.merge"})) == "held"
    assert tools.merge_calls() == []
    assert tools.merge(gate("person"), approved=frozenset({"delivery.merge"})) == "merged"


def test_open_pr_is_held_by_its_tier_before_anything_is_pushed(tools: Tools) -> None:
    for tier in ("person", "steward"):
        tools.record.approval = ""
        assert not tools.delivery.open_pr(tools.request, tools.record, permissions=gate(tier, "delivery.open_pr"))
        assert tools.record.approval == "delivery.open_pr"
    assert not tools.delivery.open_pr(tools.request, tools.record, permissions=gate("block", "delivery.open_pr"))
    assert "delivery.open_pr blocked" in tools.record.notes[-1]
    tools.git.assert_not_called()
    assert tools.gh.call_args_list == []


@pytest.mark.parametrize("tools", [{"open_pr": False, "auto_merge": False}], indirect=True)
def test_a_project_that_grants_neither_step_gets_neither_from_a_direct_call(tools: Tools) -> None:
    assert not tools.delivery.open_pr(tools.request, tools.record, permissions=gate("allow", "delivery.open_pr"))
    assert "delivery.open_pr = false" in tools.record.notes[-1]
    tools.record.ci_passed_sha = HEAD
    assert tools.merge(gate("allow")) == "held"
    assert "delivery.auto_merge = false" in tools.record.merge_hold_detail
    assert tools.gh.call_args_list == [] and tools.record.state == "pr_open"


def test_a_pass_counts_only_until_a_later_failure_and_only_for_the_confirmed_head(tools: Tools) -> None:
    assert tools.delivery.wait_ci(tools.request, tools.record) == "passed"
    tools.checks[:] = [{"name": "gates", "bucket": "fail", "link": "https://github.example/run/1"}]
    with (patch.object(tools.delivery, "_rerun", return_value=False),
          patch.object(tools.delivery, "_ci_failure", return_value={"kind": "ci"}),
          pytest.raises(Exception, match="CI failed")):
        tools.delivery.wait_ci(tools.request, tools.record)
    assert tools.record.ci_passed_sha == ""
    assert tools.merge(gate("allow")) == "held" and tools.merge_calls() == []
    # A head the PR was never confirmed at gets no CI credit.
    tools.checks[:] = [{"name": "gates", "bucket": "pass"}]
    tools.record.head_sha = "e" * 40
    with pytest.raises(Exception, match="not confirmed"):
        tools.delivery.wait_ci(tools.request, tools.record)
    assert tools.record.ci_passed_sha == ""


def test_a_github_review_hold_without_a_wait_stops_before_merging(tools: Tools) -> None:
    tools.record.ci_passed_sha, tools.record.review_decision = HEAD, "CHANGES_REQUESTED"
    assert tools.merge(gate("allow")) == "held"
    assert "CHANGES_REQUESTED" in tools.record.merge_hold_detail and tools.merge_calls() == []
