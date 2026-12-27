import asyncio
import json
from unittest.mock import AsyncMock

import pytest

from agent_runtime.adapters.host_mcp import HostBroker, register
from agent_runtime.adapters.permissions import AutoModePermissionAdapter


@pytest.fixture
def host(tmp_path):
    # The short path restriction applies only to socket binds. These tests exercise dispatch in-process.
    (tmp_path / "grant").write_text("fixture-only")
    (tmp_path / "grant").chmod(0o600)
    upstream = AsyncMock()
    upstream.call.return_value = {"content": [{"type": "text", "text": "fixture"}], "_meta": {"private": "omitted"}}
    permissions = AutoModePermissionAdapter(allow_tools=frozenset({"scys.contentSearch"}))
    return HostBroker(tmp_path, {"scys": upstream}, permissions), upstream


def call(broker, **updates):
    message = {"service": "scys", "tool": "contentSearch", "arguments": {"keyword": "query"}, "grant": "fixture-only"}
    return asyncio.run(broker.answer(json.dumps({**message, **updates}).encode()))


@pytest.mark.parametrize("params", [
    {"grant": "", "client": "claude"}, {"grant": "wrong", "client": "codex"},
    {"tool": "startAiYiRenChat"}, {"service": "other"}, {"arguments": {"keyword": "query", "pageSize": 50}},
    {"arguments": {"keyword": ""}}, {"arguments": {"keyword": "x" * 257}},
])
def test_refused_without_upstream(host, params):
    broker, upstream = host
    assert call(broker, **params)["isError"]
    upstream.call.assert_not_awaited()


@pytest.mark.parametrize("action", ["block", "defer"])
def test_host_checks_every_call(host, action):
    broker, upstream = host
    assert call(broker) == {"content": [{"type": "text", "text": "fixture"}]}
    broker.permissions = AutoModePermissionAdapter(**{f"{action}_tools": frozenset({"scys.contentSearch"})})
    assert call(broker)["isError"]
    upstream.call.assert_awaited_once_with("scys-mcp", "contentSearch", {"keyword": "query", "displayMode": 1, "pageSize": 1})


def test_rate_limit_survives_restart(host, monkeypatch):
    broker, upstream = host
    now = 1000
    monkeypatch.setattr("connectors.host.time.time", lambda: now)
    upstream.call.return_value = {"isError": True, "content": [{"type": "text", "text": json.dumps({
        "code": "MCP_RATE_LIMITED", "retryAfterSeconds": 17, "debug": "private"})}]}
    assert json.loads(call(broker)["content"][0]["text"]) == {"code": "MCP_RATE_LIMITED", "retryAfterSeconds": 17}
    now += 5
    restarted = HostBroker(broker.profile, broker.clients, broker.permissions)
    assert json.loads(call(restarted)["content"][0]["text"])["retryAfterSeconds"] == 12
    upstream.call.assert_awaited_once()
    now += 12
    upstream.call.return_value = {"isError": True, "error": {"message": "private"}}
    result = call(restarted)
    assert result["isError"] and "private" not in json.dumps(result)
    assert upstream.call.await_count == 2


def test_register_preserves_existing_profile(short_tmp_path):
    with pytest.raises(FileExistsError):
        register(short_tmp_path, short_tmp_path, "hb_scys")
    assert list(short_tmp_path.iterdir()) == []


def test_operator_decision_never_dispatches_a_search(host):
    broker, upstream = host
    request = {"operation": "claude-confirm", "confirm_tool": "contentSearch", "tool": None}
    assert call(broker, **request)["isError"]
    broker.confirm = AsyncMock(return_value=True)
    assert call(broker, **request, grant="wrong")["isError"]
    assert call(broker, **{**request, "confirm_tool": "other"})["isError"]
    broker.confirm.assert_not_awaited()
    assert call(broker, **request) == {"approved": True}
    broker.confirm.assert_awaited_once_with('contentSearch {"keyword": "query"}')
    upstream.call.assert_not_awaited()


def test_revoke_while_operator_is_deciding(host):
    broker, upstream = host

    async def confirm(keyword):
        (broker.profile / "grant").unlink()
        return True

    broker.confirm = confirm
    assert call(broker, operation="claude-confirm", confirm_tool="contentSearch", tool=None)["isError"]
    upstream.call.assert_not_awaited()
