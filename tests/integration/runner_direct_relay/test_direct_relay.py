# A node dialling the hub directly: TLS to the hub's private CA, and only from the addresses the hub names.
from __future__ import annotations

import asyncio
import logging
import ssl
from dataclasses import replace
from pathlib import Path
from typing import Any

import pytest

from agent_runtime.app.bootstrap import open_runner
from agent_runtime.app.config import parse_config
from runner.registry import WorkspaceAffinityStore
from runner.transport.relay_client import RunnerRelayAgent
from runner.transport.relay_hub import RelayNode, RunnerRelayHub
from tests.support.private_ca import ServerCert, issue
from tests.support.runner_composition import raw_config, relay
from tests.support.runner_pilot_support import write_token
from tests.support.runner_tool_gate import Node, allow, request, with_relay


def _server_tls(cert: ServerCert) -> ssl.SSLContext:
    ctx = ssl.create_default_context(ssl.Purpose.CLIENT_AUTH)
    ctx.load_cert_chain(cert.cert, cert.key)
    return ctx


async def _dial(node: Node, tmp_path: Path, *, trust: Path, peers: list[str], wait: float) -> tuple[bool, Any]:
    cert = issue(tmp_path / "pki")
    affinity = WorkspaceAffinityStore(tmp_path / "affinity.db")
    hub = RunnerRelayHub(shared_token="t0k", affinity=affinity, ssl_context=_server_tls(cert), allowed_peers=peers)
    _, port = await hub.start("127.0.0.1", 0)
    agent = RunnerRelayAgent(daemon=node.daemon, hub_url=f"wss://localhost:{port}/ws/runner", token="t0k",
                             ssl_context=ssl.create_default_context(cafile=str(trust if trust.exists() else cert.ca)))
    await agent.start()
    try:
        await asyncio.wait_for(agent.wait_connected(), timeout=wait)
    except TimeoutError:
        return False, None
    else:
        return True, await hub.run(request(readonly=True, prompt="hello"), authorizer=allow)
    finally:
        await agent.stop()
        await hub.stop()
        affinity.close()


def test_a_node_pinning_the_hubs_ca_runs_over_tls(tmp_path: Path) -> None:
    node = Node(tmp_path / "node", real_worktree=True)
    connected, result = asyncio.run(_dial(node, tmp_path, trust=tmp_path / "pki/ca-ca.pem", peers=["127.0.0.1"],
                                          wait=10))
    assert connected and result.status == "succeeded" and result.runner_id == "runner-gate"


def test_an_address_not_listed_gets_no_handshake(tmp_path: Path, caplog: pytest.LogCaptureFixture) -> None:
    node = Node(tmp_path / "node", real_worktree=True)
    with caplog.at_level(logging.WARNING, logger="runner.transport.relay_hub"):
        connected, _ = asyncio.run(_dial(node, tmp_path, trust=tmp_path / "pki/ca-ca.pem", peers=["100.64.0.2"],
                                         wait=1.5))
    assert not connected and "from 127.0.0.1: not an allowed peer" in caplog.text


def test_a_node_trusting_another_ca_does_not_connect(tmp_path: Path) -> None:
    other = issue(tmp_path / "other", name="other")
    node = Node(tmp_path / "node", real_worktree=True)
    connected, _ = asyncio.run(_dial(node, tmp_path, trust=other.ca, peers=["127.0.0.1"], wait=1.5))
    assert not connected


def test_hibernaut_starts_while_the_private_address_is_not_up(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    cert = issue(tmp_path / "pki")
    write_token(tmp_path / "relay.token")
    cfg = parse_config(raw_config(tmp_path, relay(
        token_file="relay.token", listen_host="192.0.2.1", tls_cert_file=str(cert.cert), tls_key_file=str(cert.key),
        allowed_peers=["192.0.2.2"],
    )), base_dir=tmp_path)
    handle = open_runner(cfg)
    assert handle is not None

    async def scenario() -> None:
        await handle.start()
        assert handle.address is None and handle.started
        await handle.stop()

    asyncio.run(scenario())
    assert "relay hub cannot listen on 192.0.2.1 yet" in capsys.readouterr().err


def test_a_node_token_admits_its_own_runner_id_from_its_own_address(tmp_path: Path,
                                                                    caplog: pytest.LogCaptureFixture) -> None:
    async def scenario(node: Node, token: str, nodes: dict[str, RelayNode]) -> bool:
        affinity = WorkspaceAffinityStore(tmp_path / f"{token}.db")
        hub = RunnerRelayHub(affinity=affinity, nodes=nodes)
        _, port = await hub.start("127.0.0.1", 0)
        agent = RunnerRelayAgent(daemon=node.daemon, hub_url=f"ws://127.0.0.1:{port}/ws/runner", token=token)
        await agent.start()
        try:
            await asyncio.wait_for(agent.wait_connected(), timeout=1.5)
        except TimeoutError:
            return False
        finally:
            await agent.stop()
            await hub.stop()
            affinity.close()
        return True

    node = Node(tmp_path / "node", runner_id="mm5", real_worktree=True)
    here = RelayNode(token="mm5-token", peers=frozenset({"127.0.0.1"}))
    other = RelayNode(token="mbp-token")
    with caplog.at_level(logging.WARNING, logger="runner.transport.relay_hub"):
        assert asyncio.run(scenario(node, "mm5-token", {"mm5": here, "mbp": other}))
        assert not asyncio.run(scenario(node, "mbp-token", {"mm5": here, "mbp": other}))
        away = RelayNode(token="mm5-token", peers=frozenset({"100.64.0.2"}))
        assert not asyncio.run(scenario(node, "mm5-token", {"mm5": away, "mbp": other}))
    assert "invalid token for runner 'mm5'" in caplog.text and "'mm5' may not connect from 127.0.0.1" in caplog.text


def test_two_nodes_cannot_share_a_token(tmp_path: Path) -> None:
    affinity = WorkspaceAffinityStore(tmp_path / "a.db")
    with pytest.raises(ValueError, match="token of its own"):
        RunnerRelayHub(affinity=affinity, nodes={"mm5": RelayNode(token="t"), "mbp": RelayNode(token="t")})
    affinity.close()


@pytest.mark.parametrize("lie", ["runner_id", "log_ref"])
def test_a_node_cannot_book_its_run_to_another_node(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, lie: str) -> None:
    node = Node(tmp_path / "node", runner_id="mm5", real_worktree=True)
    run = node.daemon.run

    async def lying(req: Any, **kw: Any) -> Any:
        res = await run(req, **kw)
        if lie == "runner_id":
            return replace(res, runner_id="mbp")
        assert res.log_ref is not None
        return replace(res, log_ref=replace(res.log_ref, runner_id="mbp"))

    monkeypatch.setattr(node.daemon, "run", lying)

    async def use(hub: RunnerRelayHub) -> Any:
        return await hub.run(request(readonly=True, prompt="hello"), authorizer=allow)

    result = asyncio.run(with_relay(node, tmp_path, use))
    assert (result.runner_id, result.status, result.error_kind, result.log_ref) == ("mm5", "failed", "permission_denied", None)
    assert "reported this run as 'mbp'" in (result.error_summary or "")
