# The Relay token file and the hub's admission of node connections, shared by every node service.
from __future__ import annotations

import asyncio
import logging
from pathlib import Path
from typing import Any

import pytest

from runner.protocol import RunnerCapabilities
from runner.registry import WorkspaceAffinityStore
from runner.transport.auth import read_relay_token
from runner.transport.relay_hub import RunnerRelayHub
from runner.transport.ws_protocol import WSConnectionClosed, client_handshake, recv_json, send_json
from tests.support.runner_safety import _req
from tests.support.runner_support import write_token


def test_relay_token_must_be_a_private_long_token(tmp_path: Path) -> None:
    path = tmp_path / "t"
    token = write_token(path)
    assert read_relay_token(path) == token
    for mode in (0o640, 0o604):
        path.chmod(mode)
        with pytest.raises(ValueError, match="chmod 600"):
            read_relay_token(path)
    path.chmod(0o600)
    for text in ("", "short", "x" * 20 + " " + "y" * 20, "ä" * 40):
        path.write_text(text, encoding="utf-8")
        with pytest.raises(ValueError) as err:
            read_relay_token(path)
        assert not text or text not in str(err.value)
    with pytest.raises(ValueError):
        read_relay_token(tmp_path / "missing")
    with pytest.raises(ValueError):
        read_relay_token(tmp_path)


def _caps(runner_id: str = "n1", slots: int = 1) -> dict[str, Any]:
    raw = {
        "schema_version": "runner.v1", "runner_id": runner_id, "namespaces": ["hb"], "projects": ["hibernaut"],
        "worktree_backend": "git", "interactive_surface": "none", "labels": {}, "executors": [],
        "slots": {"max_concurrent": slots, "active_runs": 0, "available": slots}, "reported_at": "2026-01-01T00:00:00+00:00",
    }
    return RunnerCapabilities.from_dict(raw).to_dict()


async def _hello(port: int, token: str, caps: dict[str, Any]) -> tuple[Any, Any, dict[str, Any]]:
    reader, writer = await asyncio.open_connection("127.0.0.1", port)
    await client_handshake(reader, writer, host=f"127.0.0.1:{port}", path="/ws/runner")
    await send_json(writer, {"type": "hello", "token": token, "capabilities": caps, "ready_work_keys": []}, mask=True)
    return reader, writer, await recv_json(reader, writer, expect_masked=False, send_masked=True)


def test_relay_refuses_bad_tokens_and_nodes_it_does_not_admit(tmp_path: Path, caplog: pytest.LogCaptureFixture) -> None:
    caplog.set_level(logging.DEBUG)
    token = "k" * 40
    unhandled: list[dict[str, Any]] = []

    def admit(caps: RunnerCapabilities) -> str | None:
        if caps.runner_id != "n1":
            return "unknown runner"
        return None if caps.slots.max_concurrent == 1 else "one slot only"

    async def scenario() -> None:
        asyncio.get_running_loop().set_exception_handler(lambda _loop, ctx: unhandled.append(ctx))
        affinity = WorkspaceAffinityStore(tmp_path / "a.db")
        hub = RunnerRelayHub(shared_token=token, affinity=affinity, admit=admit)
        _, port = await hub.start()
        try:
            for bad, caps in ((("x" * 40), _caps()), ("ключ" * 10, _caps()), ("", _caps()), (token, _caps("n2")), (token, _caps(slots=2))):
                with pytest.raises(WSConnectionClosed) as closed:
                    await _hello(port, bad, caps)
                assert closed.value.code == 4001
            # Hanging up half way through the handshake or a frame is not an error worth a traceback.
            for junk in (b"", b"GET /ws", b"G" * 100_000):
                _, writer = await asyncio.open_connection("127.0.0.1", port)
                writer.write(junk)
                writer.close()
            assert hub.registry.list_online() == []
            reader, writer, welcome = await _hello(port, token, _caps())
            assert welcome["type"] == "welcome" and [n.runner_id for n in hub.registry.list_online()] == ["n1"]
            # A heartbeat cannot widen what the hello was admitted with.
            await send_json(writer, {"type": "pong", "conn_epoch": welcome["conn_epoch"], "capabilities": _caps(slots=8)}, mask=True)
            with pytest.raises(WSConnectionClosed):
                await recv_json(reader, writer, expect_masked=False, send_masked=True)
            while hub.registry.list_online():
                await asyncio.sleep(0.02)
            writer.close()
            await asyncio.sleep(0.1)
        finally:
            await hub.stop()
            affinity.close()

    asyncio.run(asyncio.wait_for(scenario(), timeout=20))
    assert unhandled == []
    assert token not in caplog.text and "x" * 40 not in caplog.text


def test_lost_connection_error_names_the_node(tmp_path: Path) -> None:
    from runner.transport.relay_hub import RunnerConnectionLostError

    async def scenario() -> None:
        affinity = WorkspaceAffinityStore(tmp_path / "a.db")
        hub = RunnerRelayHub(shared_token="k" * 40, affinity=affinity)
        _, port = await hub.start()
        caps = _caps()
        caps["executors"] = [{"executor_id": "e", "driver": "custom", "supports_resume": False, "supports_stream_json": False, "interactive_surface": "none"}]
        reader, writer, _welcome = await _hello(port, "k" * 40, caps)
        run = asyncio.create_task(hub.run(_req("run_lost", executor_id="e", readonly=True)))
        assert (await recv_json(reader, writer, expect_masked=False, send_masked=True))["type"] == "run.submit"
        writer.close()
        with pytest.raises(RunnerConnectionLostError) as lost:
            await run
        assert (lost.value.runner_id, lost.value.run_id) == ("n1", "run_lost")
        await hub.stop()
        affinity.close()

    asyncio.run(asyncio.wait_for(scenario(), timeout=20))
