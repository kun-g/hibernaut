# The Codex daemon restarts itself to update, which kills the broker's cached control connection. The next call
# reconnects once when the dead connection fails before the tool call, and never replays a tool call.
import asyncio
from contextlib import asynccontextmanager

import pytest

from connectors import scys
from connectors import websocket as ws

SETTINGS = {"mcp_servers": {"scys-mcp": {"url": "https://mcp.scys.com/mcp"}}}
STATUS = {"data": [{"name": "scys-mcp", "httpOrigin": "https://mcp.scys.com", "authStatus": "oAuth",
                    "tools": {"contentSearch": {}}}]}


class Daemon:
    # One daemon process; dead() makes every later request on its connections fail like a closed socket.
    def __init__(self, name, fail_on=None):
        self.name = name
        self.fail_on = fail_on
        self.alive = True
        self.methods = []

    async def request(self, method, params):
        self.methods.append(method)
        if not self.alive or method == self.fail_on:
            raise ws.WSClosed("eof")
        if method == "config/read":
            return {"config": SETTINGS}
        if method == "thread/start":
            return {"thread": {"id": f"{self.name}-thread"}}
        if method == "thread/unsubscribe":
            return {}
        if method == "mcpServerStatus/list":
            return STATUS
        assert method == "mcpServer/tool/call" and params["threadId"] == f"{self.name}-thread"
        return {"content": [{"type": "text", "text": self.name}]}


def wire(monkeypatch, daemons):
    opened = []

    @asynccontextmanager
    async def control(path):
        if not daemons:
            raise FileNotFoundError(path)
        opened.append(daemons[0])
        yield daemons[0]

    monkeypatch.setattr(scys, "control_connection", control)
    return opened


def proxy(tmp_path):
    return scys.CodexCredentialProxyClient(tmp_path, tmp_path, "https://mcp.scys.com")


ARGS = ("scys-mcp", "contentSearch", {"keyword": "k"})


def test_reconnects_after_daemon_restart(monkeypatch, tmp_path):
    async def run():
        old, new = Daemon("old"), Daemon("new")
        daemons = [old]
        opened = wire(monkeypatch, daemons)
        client = proxy(tmp_path)
        assert (await client.call(*ARGS))["content"][0]["text"] == "old"
        old.alive = False
        daemons[0] = new
        assert (await client.call(*ARGS))["content"][0]["text"] == "new"
        assert opened == [old, new]
        assert old.methods.count("mcpServer/tool/call") == 1
        assert new.methods == ["config/read", "thread/start", "mcpServerStatus/list", "mcpServer/tool/call"]
        await client.close()
    asyncio.run(run())


def test_never_replays_a_tool_call(monkeypatch, tmp_path):
    async def run():
        daemon = Daemon("only")
        opened = wire(monkeypatch, [daemon])
        client = proxy(tmp_path)
        await client.call(*ARGS)
        daemon.fail_on = "mcpServer/tool/call"
        with pytest.raises(ConnectionError):
            await client.call(*ARGS)
        assert opened == [daemon]
        assert daemon.methods.count("mcpServer/tool/call") == 2
    asyncio.run(run())


@pytest.mark.parametrize("fail_on", ["config/read", "thread/start", "mcpServerStatus/list"])
def test_fresh_connection_failure_is_not_retried(monkeypatch, tmp_path, fail_on):
    async def run():
        daemon = Daemon("only", fail_on=fail_on)
        opened = wire(monkeypatch, [daemon])
        with pytest.raises(ConnectionError):
            await proxy(tmp_path).call(*ARGS)
        assert opened == [daemon]
        assert "mcpServer/tool/call" not in daemon.methods
    asyncio.run(run())


def test_daemon_down_is_unavailable(monkeypatch, tmp_path):
    async def run():
        wire(monkeypatch, [])
        with pytest.raises(ConnectionError):
            await proxy(tmp_path).call(*ARGS)
    asyncio.run(run())


def test_retries_only_once(monkeypatch, tmp_path):
    async def run():
        first, second = Daemon("first"), Daemon("second", fail_on="config/read")
        daemons = [first]
        opened = wire(monkeypatch, daemons)
        client = proxy(tmp_path)
        await client.call(*ARGS)
        first.alive = False
        daemons[0] = second
        with pytest.raises(ConnectionError):
            await client.call(*ARGS)
        assert opened == [first, second]
        assert second.methods == ["config/read"]
    asyncio.run(run())
