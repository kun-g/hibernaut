import hashlib
import json
from unittest.mock import Mock, patch

import pytest

from agent_runtime.adapters.gitlab_merge_mcp import MergeSession
from agent_runtime.adapters.permissions import AutoModePermissionAdapter, ProxyResponse

ARGS = dict(project_path="fixture/infra", mr_iid=3, expected_head_sha="a" * 40,
            summary="Merge the fixture", reason="Exercise the fixture", recovery="Revert the fixture commit")
BASE = dict(id="exec-test", **{key: ARGS[key] for key in ("project_path", "mr_iid", "expected_head_sha")})


@pytest.fixture
def session(tmp_path):
    tmp_path.chmod(0o700)
    (tmp_path / "merge.toml").write_text('projects=["fixture/infra"]\nproxy_url="http://127.0.0.1:1"')
    (tmp_path / "proxy-token").write_text("only-for-local-proxy")
    (tmp_path / "proxy-token").chmod(0o600)
    return MergeSession(tmp_path, "hb/codex/proj:demo", "sess_A",
                        AutoModePermissionAdapter(allow_tools=frozenset({"gitlab.request_merge", "gitlab.merge_status"})))


@pytest.mark.parametrize("field,value", [("project_path", "other/project"), ("mr_iid", True),
                         ("mr_iid", -1), ("expected_head_sha", "latest"), ("summary", "x" * 61),
                         ("caller", "someone"), ("session", "another"), ("reason", ""), ("dry_run", True)])
def test_invalid_or_untrusted_context_never_leaves_host(session, field, value):
    with patch("agent_runtime.adapters.gitlab_merge_mcp.CredentialProxyClient") as client:
        assert session.call("request_merge", {**ARGS, field: value})["isError"]
        client.assert_not_called()


@pytest.mark.parametrize("project,allowed", [("ops.team/tools/infra", True), ("a/" + "b" * 253, True),
                                              ("a/" + "b" * 254, False)])
def test_configured_project_paths_match_the_center_contract(tmp_path, project, allowed):
    tmp_path.chmod(0o700)
    (tmp_path / "merge.toml").write_text(f'projects=["{project}"]\nproxy_url="http://127.0.0.1:1"')
    if allowed:
        assert project in MergeSession(tmp_path, "caller", "session", AutoModePermissionAdapter()).projects
    else:
        with pytest.raises(ValueError, match="GitLab project paths"):
            MergeSession(tmp_path, "caller", "session", AutoModePermissionAdapter())


def test_submit_conflict_reports_head_ci_and_replay_without_private_details(session):
    with patch("agent_runtime.adapters.gitlab_merge_mcp.CredentialProxyClient") as client:
        client.return_value.call_service.return_value = ProxyResponse(409, "private diagnostics")
        result = session.call("request_merge", ARGS)
        assert result["isError"]
        text = result["content"][0]["text"]
        assert "409" in text and "successful pipeline" in text and "original fields" in text
        assert "private diagnostics" not in text


def test_timeout_replays_same_scoped_request_and_no_legacy_fallback(session):
    with patch("agent_runtime.adapters.gitlab_merge_mcp.CredentialProxyClient") as factory:
        call = factory.return_value.call_service
        call.side_effect = [TimeoutError(), ProxyResponse(404, "private diagnostics"),
                            ProxyResponse(200, json.dumps({**BASE, "status": "pending"}))]
        assert session.call("request_merge", ARGS)["isError"]
        assert "404" in str(session.call("request_merge", ARGS))
        assert "pending" in str(session.call("request_merge", ARGS))
        assert len(set(str(x) for x in call.call_args_list)) == 1
        assert call.call_args.kwargs["path"] == "/v1/hibernaut/gitlab/merge-requests"
        key = hashlib.sha256(f'["fixture/infra",3,"{"a" * 40}"]'.encode()).hexdigest()
        for attempt in factory.call_args_list:
            assert attempt.kwargs["headers"] == {
                "X-HB-Caller": "hb/codex/proj:demo", "X-HB-Session": "sess_A", "Idempotency-Key": key,
            }


@pytest.mark.parametrize("status", ["pending", "approved-executing", "expired", "denied", "failed", "uncertain"])
def test_approval_and_execution_state_are_separate(session, status):
    with patch("agent_runtime.adapters.gitlab_merge_mcp.CredentialProxyClient") as factory:
        factory.return_value.call_service.return_value = ProxyResponse(200, json.dumps({
            **BASE, "status": status, "stdout": "private", "result": {"state": "merged", "secret": "private"},
        }))
        answer = session.call("merge_status", {"id": BASE["id"]})
        assert json.loads(answer["content"][0]["text"]) == {**BASE, "status": status}


@pytest.mark.parametrize("change", [{"sha": "b" * 40}, {"state": "opened"}, {"sha": None}])
def test_completed_requires_gitlab_evidence_for_the_exact_card(session, change):
    result = {"state": "merged", "sha": "a" * 40, **change}
    assert session.receipt({**BASE, "status": "completed", "result": result}, ARGS)["isError"]


def test_fast_forward_receipt_and_status_scope(session):
    result = {"state": "merged", "sha": "a" * 40}
    record = {**BASE, "status": "completed", "result": result | {"stdout": "private"}}
    out = session.receipt(record, {"id": BASE["id"]})
    assert json.loads(out["content"][0]["text"]) == {**BASE, "status": "completed", "result": result}
    assert session.receipt(record, {"id": "exec-other"})["isError"]
    assert session.receipt(record, ARGS | {"mr_iid": 4})["isError"]


def test_gate_blocks_both_tools_before_proxy(session):
    session.permissions = Mock()
    session.permissions.check.return_value.action = "defer"
    with patch("agent_runtime.adapters.gitlab_merge_mcp.CredentialProxyClient") as client:
        for tool, args in [("request_merge", ARGS), ("merge_status", {"id": BASE["id"]})]:
            assert session.call(tool, args)["isError"]
            session.permissions.check.assert_called_with("gitlab." + tool, args)
        client.assert_not_called()
