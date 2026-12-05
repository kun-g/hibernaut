from unittest.mock import Mock

import pytest

from agent_runtime.adapters.channels.mcp_server import MCPServerAdapter


@pytest.mark.parametrize("missing, reason", [("deliveries", "delivery records"), ("usage", "workspace usage")])
def test_abandon_returns_refusal_when_dependency_missing(missing, reason):
    server = MCPServerAdapter(
        handler=Mock(), sessions=Mock(), workspaces=Mock(), lock=Mock(),
        deliveries=None if missing == "deliveries" else Mock(),
        usage=None if missing == "usage" else Mock(),
    )
    reply = server.handle_rpc({
        "jsonrpc": "2.0", "id": 1, "method": "tools/call",
        "params": {"name": "hibernaut_abandon_delivery", "arguments": {"work_key": "task", "reason": "duplicate"}},
    })
    assert "result" in reply, reply
    result = reply["result"]["structuredContent"]
    assert result["abandoned"] is False
    assert reason in result["reason"]
