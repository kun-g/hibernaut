import asyncio
from unittest.mock import AsyncMock, Mock, patch

from tests.integration.host_mcp import test_native_clients as clients


def test_approval_search_waits_for_both_native_servers(tmp_path):
    statuses = iter(("pending", "connected"))
    approval = None

    async def control(proc, rid, subtype, **params):
        nonlocal approval
        if subtype == "initialize":
            return {"capabilities": ["mcp_call_check_permissions_v1"]}
        if subtype == "mcp_status":
            approval = next(statuses)
            return {"mcpServers": [{"name": "hb_scys", "status": "connected"},
                                   {"name": "hb_scys_approval", "status": approval}]}
        assert subtype == "mcp_call"
        assert approval == "connected", "search issued before the approval server connected"
        return "ok"

    proc = Mock(communicate=AsyncMock())
    with patch.object(asyncio, "create_subprocess_exec", AsyncMock(return_value=proc)), \
            patch.object(clients, "claude_control", control), patch.object(asyncio, "sleep", AsyncMock()):
        result = asyncio.run(clients.native_call("claude", "manual", {}, tmp_path, tmp_path,
                            extra_args=("--permission-prompt-tool", "mcp__hb_scys_approval__confirm")))
    assert result == "ok"
