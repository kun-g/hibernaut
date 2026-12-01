# A node dialling the hub across a private network (wss, the hub's own CA, an address allowlist) and the host fallback.
from __future__ import annotations

import asyncio
from pathlib import Path
from typing import Any

import pytest

from agent_runtime.app.bootstrap import open_runner
from agent_runtime.app.config import parse_config
from runner.agent_service import parse_agent_service_config
from tests.support.runner_composition import raw_config, relay
from tests.support.runner_pilot_support import write_token

_DIRECT = {"listen_host": "100.64.0.1", "tls_cert_file": "hub.pem", "tls_key_file": "hub.key",
           "allowed_peers": ["100.64.0.2"]}
_FALLBACK = {"readonly_only": True, "runner_id": "hb-host", "fallback_command": "/usr/bin/claude"}


def _runner(tmp_path: Path, **kw: Any):
    tokens = {} if "nodes" in kw else {"token_file": "t"}
    return parse_config(raw_config(tmp_path, relay(**tokens, **kw)), base_dir=tmp_path).runner


def test_a_hub_beyond_loopback_takes_tls_and_named_peers(tmp_path: Path) -> None:
    link = _runner(tmp_path, **_DIRECT)
    assert link.tls_cert_file == str(tmp_path / "hub.pem") and link.allowed_peers == ("100.64.0.2",)


@pytest.mark.parametrize(
    ("drop", "change", "message"),
    [
        ("tls_cert_file", {}, "go together"),
        ("allowed_peers", {}, "needs tls_cert_file, tls_key_file and allowed_peers"),
        (None, {"allowed_peers": ["mm5.example"]}, "not an IP address"),
        (None, {"allowed_peers": []}, "needs tls_cert_file"),
    ],
)
def test_a_hub_beyond_loopback_refuses_to_start_open(tmp_path: Path, drop: str | None, change: dict[str, Any],
                                                     message: str) -> None:
    section = {k: v for k, v in {**_DIRECT, **change}.items() if k != drop}
    with pytest.raises(ValueError, match=message):
        _runner(tmp_path, **section)


def test_the_fallback_names_this_host(tmp_path: Path) -> None:
    link = _runner(tmp_path, **_FALLBACK, fallback_model="sonnet")
    assert (link.fallback_command, link.fallback_model, link.runner_id) == ("/usr/bin/claude", "sonnet", "hb-host")


@pytest.mark.parametrize(
    ("change", "message"),
    [
        ({"readonly_only": False}, "needs readonly_only = true"),
        ({"runner_id": "local"}, 'other than "local"'),
        ({"fallback_command": "claude"}, "absolute path"),
        ({"fallback_model": "a b"}, "model name"),
        ({"fallback_command": None, "fallback_model": "sonnet"}, "needs runner.fallback_command"),
        ({"runner_id": " local "}, 'other than "local"'),
        ({"runner_id": "hb@sg"}, 'cannot contain "@"'),
        ({"runner_id": "mm5", "nodes": {"mm5": {"token_file": "a"}}}, "cannot be a node's runner_id"),
    ],
)
def test_the_fallback_is_read_only_and_named(tmp_path: Path, change: dict[str, Any], message: str) -> None:
    section = {k: v for k, v in {**_FALLBACK, **change}.items() if v is not None}
    with pytest.raises(ValueError, match=message):
        _runner(tmp_path, **section)


def test_the_fallback_is_for_relay_only(tmp_path: Path) -> None:
    raw = raw_config(tmp_path, {"enabled": True, "allow_tools": ["Bash"], **_FALLBACK})
    with pytest.raises(ValueError, match='for mode = "relay" only'):
        parse_config(raw, base_dir=tmp_path)


def _node(tmp_path: Path, relay_table: dict[str, str]) -> dict[str, Any]:
    return {
        "runner": {"runner_id": "mm5", "max_concurrent": 1, "worktree_backend": "git", "interactive_surface": "none",
                   "readonly_only": True, "state_dir": "state", "logs_dir": "logs"},
        "namespaces": {"hb": {"prefix": "hb", "allowed_callers": ["hibernaut"]}},
        "projects": {"hibernaut": {"checkout_path": str(tmp_path / "repo"), "default_base_ref": "origin/main"}},
        "executors": {"remote-claude": {"cli": "claude", "command": "/usr/bin/claude"}},
        "relay": {"token_file": "relay.token", **relay_table},
    }


def test_a_node_dials_wss_with_its_hubs_ca(tmp_path: Path) -> None:
    url = "wss://hub.netbird.example:8790/ws/runner"
    config = parse_agent_service_config(_node(tmp_path, {"url": url, "ca_file": "hub-ca.pem"}), base_dir=tmp_path)
    assert (config.relay_url, config.ca_file) == (url, tmp_path / "hub-ca.pem")


@pytest.mark.parametrize(
    ("relay_table", "message"),
    [
        ({"url": "wss://hub.example:8790/ws/runner"}, "ca_file is required"),
        ({"url": "ws://hub.example:8790/ws/runner", "ca_file": "c"}, "must be ws://127.0.0.1"),
        ({"url": "ws://127.0.0.1:8790/ws/runner", "ca_file": "c"}, "for wss only"),
        ({"url": "wss://hub.example/ws/runner", "ca_file": "c"}, "must be ws://127.0.0.1"),
        ({"url": "wss://u:p@hub.example:8790/ws/runner", "ca_file": "c"}, "must be ws://127.0.0.1"),
        ({"url": "wss://hub.example:8790/other", "ca_file": "c"}, "must be ws://127.0.0.1"),
        ({"url": "wss://hub.example:99999/ws/runner", "ca_file": "c"}, "must be ws://127.0.0.1"),
    ],
)
def test_a_node_dials_nothing_else(tmp_path: Path, relay_table: dict[str, str], message: str) -> None:
    with pytest.raises(ValueError, match=message):
        parse_agent_service_config(_node(tmp_path, relay_table), base_dir=tmp_path)


def test_each_node_brings_its_own_token_and_address(tmp_path: Path) -> None:
    nodes = {"mm5": {"token_file": "mm5.token", "address": "100.64.0.2"},
             "mbp": {"token_file": "mbp.token", "address": "100.64.0.3"}}
    link = parse_config(raw_config(tmp_path, relay(
        listen_host="100.64.0.1", tls_cert_file="hub.pem", tls_key_file="hub.key", nodes=nodes,
    )), base_dir=tmp_path).runner
    assert [(n.runner_id, n.token_file, n.address) for n in link.nodes] == [
        ("mm5", str(tmp_path / "mm5.token"), "100.64.0.2"), ("mbp", str(tmp_path / "mbp.token"), "100.64.0.3")]
    assert link.allowed_peers == ("100.64.0.2", "100.64.0.3")


@pytest.mark.parametrize(
    ("section", "message"),
    [
        ({"token_file": "t", "nodes": {"mm5": {"token_file": "a"}}}, "drop runner.token_env"),
        ({"nodes": {"mm5": {"token_file": "a"}, "mbp": {"token_file": "a"}}}, "token file of its own"),
        ({"nodes": {"mm5": {}}}, "token_file is required"),
        ({"nodes": {"mm5": {"token_file": "a", "address": "mm5.local"}}}, "not an IP address"),
        ({"nodes": {"mm5": {"token_file": "a", "port": 1}}}, "unknown keys"),
        ({"nodes": {"../x": {"token_file": "a"}}}, "cannot be used"),
        ({"listen_host": "100.64.0.1", "tls_cert_file": "c", "tls_key_file": "k",
          "nodes": {"mm5": {"token_file": "a", "address": "100.64.0.2"}, "mbp": {"token_file": "b"}}},
         "every node needs an address"),
        # A list beside the nodes would let a node without an address in from any address on it.
        ({"listen_host": "100.64.0.1", "tls_cert_file": "c", "tls_key_file": "k", "allowed_peers": ["100.64.0.2"],
          "nodes": {"mm5": {"token_file": "a", "address": "100.64.0.2"}, "mbp": {"token_file": "b"}}},
         "instead of runner.allowed_peers"),
    ],
)
def test_node_tokens_are_separate_and_complete(tmp_path: Path, section: dict[str, Any], message: str) -> None:
    with pytest.raises(ValueError, match=message):
        parse_config(raw_config(tmp_path, relay(**section)), base_dir=tmp_path)


def test_hibernaut_reads_each_node_token_and_refuses_a_shared_one(tmp_path: Path) -> None:
    write_token(tmp_path / "mm5.token")
    token = write_token(tmp_path / "mbp.token")
    raw = raw_config(tmp_path, relay(nodes={"mm5": {"token_file": "mm5.token"}, "mbp": {"token_file": "mbp.token"}}))
    handle = open_runner(parse_config(raw, base_dir=tmp_path))
    assert handle is not None
    asyncio.run(handle.stop())
    (tmp_path / "mm5.token").write_text(token + "\n", encoding="ascii")
    with pytest.raises(ValueError, match="same token"):
        open_runner(parse_config(raw, base_dir=tmp_path))
