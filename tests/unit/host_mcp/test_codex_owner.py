import asyncio
from contextlib import asynccontextmanager
from unittest.mock import AsyncMock

import pytest

from agent_runtime.adapters.credential_proxy import codex_mcp
from connectors import scys


def owner(monkeypatch, tmp_path, settings):
    rpc = AsyncMock()
    config = {"mcp_servers": {"scys-mcp": settings, "unrelated": {"enabled": True}},
              "plugins": {"other": {"enabled": True}}}

    async def request(method, params):
        if method == "config/read":
            return {"config": config}
        if method == "thread/start":
            assert params["ephemeral"] and params["sandbox"] == "read-only"
            assert params["config"]["mcp_servers.unrelated.enabled"] is False
            assert params["config"]["plugins.other.enabled"] is False
            assert "approvalPolicy" not in params
            return {"thread": {"id": "only-owned-thread"}}
        if method == "thread/unsubscribe":
            assert params["threadId"] == "only-owned-thread"
            return {}
        if method == "mcpServerStatus/list":
            return {"data": [{"name": "scys-mcp", "httpOrigin": "https://mcp.scys.com",
                              "authStatus": "oAuth", "tools": {"contentSearch": {}}}]}
        assert method == "mcpServer/tool/call" and params["threadId"] == "only-owned-thread"
        assert params["server"] == "scys-mcp" and params["tool"] == "contentSearch"
        return {"content": []}

    rpc.request.side_effect = request

    @asynccontextmanager
    async def control(path):
        assert path == tmp_path / "app-server-control/app-server-control.sock"
        yield rpc

    monkeypatch.setattr(scys, "control_connection", control)
    return codex_mcp.CodexCredentialProxyClient(tmp_path, tmp_path, "https://mcp.scys.com"), rpc


@pytest.mark.parametrize("setting", [
    {"enabled": False}, {"default_tools_approval_mode": "prompt"},
    {"tools": {"contentSearch": {"approval_mode": "prompt"}}}, {"disabled_tools": ["contentSearch"]},
    {"enabled_tools": []}, {"url": "https://unrelated.invalid/mcp"},
])
def test_owner_policy_precedes_thread_creation(monkeypatch, tmp_path, setting):
    async def run():
        proxy, rpc = owner(monkeypatch, tmp_path, {"url": "https://mcp.scys.com/mcp", **setting})
        assert (await proxy.call("scys-mcp", "contentSearch", {"keyword": "k"}))["isError"]
        await proxy.close()
        assert [args.args[0] for args in rpc.request.await_args_list] == ["config/read"]
    asyncio.run(run())


def test_rechecks_policy_without_replaying_calls(monkeypatch, tmp_path):
    async def run():
        settings = {"url": "https://mcp.scys.com/mcp"}
        proxy, rpc = owner(monkeypatch, tmp_path, settings)
        args = ("scys-mcp", "contentSearch", {"keyword": "k"})
        await proxy.call(*args)
        settings["disabled_tools"] = ["contentSearch"]
        assert (await proxy.call(*args))["isError"]
        await proxy.close()
        assert [item.args[0] for item in rpc.request.await_args_list] == [
            "config/read", "thread/start", "mcpServerStatus/list", "mcpServer/tool/call",
            "config/read", "thread/unsubscribe"]
    asyncio.run(run())
