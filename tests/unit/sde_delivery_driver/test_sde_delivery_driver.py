# Who calls the delivery tools is role data (skills/sde/role.toml delivery, "code" by default) that one project can
# override ([projects.<p>.delivery] driver). With "agent" the developer session gets the hibernaut_delivery MCP
# server, which answers only a delivery turn of its own session.
from __future__ import annotations

import asyncio
import json
from pathlib import Path
from typing import Any
from unittest.mock import Mock

import pytest

from agent_runtime.adapters.delivery.pr_delivery import DELIVERY_TOOLS
from agent_runtime.adapters.executor_cli import delivery_mcp
from agent_runtime.adapters.executor_cli.delivery_tools import DeliveryToolbox, mcp_server, socket_path
from agent_runtime.adapters.executor_cli.role_spec import BUILTIN_ROLE_SPECS
from agent_runtime.app.config import parse_config
from tests.support.role_as_data import executor, raw


@pytest.fixture
def root(tmp_path: Path) -> Path:
    (tmp_path / "checkout").mkdir()
    return tmp_path


def config(root: Path, delivery: dict[str, Any] | None) -> dict[str, Any]:
    cfg = raw(root, root / "checkout")
    if delivery is not None:
        cfg["projects"]["demo"]["delivery"] = delivery
    return cfg


def test_the_sde_role_delivers_in_code_order_unless_a_project_says_agent(root: Path) -> None:
    sde = BUILTIN_ROLE_SPECS["sde"]
    assert sde.delivery == "code"
    assert [p.name for p in sde.delivery_instructions] == ["DELIVERING.md"]
    assert "# Delivering with the tools" in sde.delivery_instructions[0].read_text()
    for delivery, agent in ((None, False), ({"open_pr": True}, False), ({"open_pr": True, "driver": "code"}, False),
                            ({"open_pr": True, "driver": "agent"}, True), ({"driver": "agent"}, False)):
        cfg = parse_config(config(root, delivery), base_dir=root)
        assert executor(cfg, "sde")._agent_delivery is agent, delivery


def test_an_unknown_driver_and_a_data_role_that_delivers_are_refused(root: Path) -> None:
    with pytest.raises(ValueError, match="driver must be one of code, agent, got 'robot'"):
        parse_config(config(root, {"open_pr": True, "driver": "robot"}), base_dir=root)
    role = {"instructions": ["roles/SKILL.md"], "report": "roles/report.json", "delivery": "agent"}
    with pytest.raises(ValueError, match="only the built-in sde delivers"):
        parse_config(raw(root, root / "checkout", role=role), base_dir=root)


def test_the_stdio_server_lists_the_three_tools_and_answers_when_no_delivery_turn_runs(tmp_path: Path) -> None:
    assert delivery_mcp.TOOL_NAMES == DELIVERY_TOOLS
    assert [t["name"] for t in delivery_mcp.tool_definitions()] == list(DELIVERY_TOOLS)
    reply = delivery_mcp.handle(str(tmp_path / "none.sock"), "t", {
        "jsonrpc": "2.0", "id": 1, "method": "tools/call", "params": {"name": "merge", "arguments": {}}})
    assert reply is not None and reply["result"]["isError"] is True
    assert "Hibernaut is not delivering this task right now" in reply["result"]["content"][0]["text"]
    server = mcp_server("sess-1", "tok")
    assert server["args"][-2:] == [str(socket_path("sess-1")), "tok"]
    assert len(str(socket_path("sess-1"))) <= 100 and socket_path("sess-1") != socket_path("sess-2")


def test_only_the_session_s_token_reaches_the_tools() -> None:
    delivery = Mock()
    delivery.run_tool.return_value = ("done", None)
    delivery.record.return_value = Mock(base_sha="", state="pr_open", pr_url="u", head_sha="h", bump="", ci="",
                                        merge_hold="", approval="", problem="", handback={}, notes=[])
    box = DeliveryToolbox(delivery, Mock(work_key="k"), token="right", permissions=Mock(), approved=frozenset(),
                          is_interrupted=lambda: False, should_detach=lambda: False, unreviewed=lambda *_: "")
    refused = asyncio.run(box._answer(json.dumps({"token": "wrong", "name": "open_pr"}).encode()))  # pyright: ignore[reportPrivateUsage]
    assert refused == {"text": "this session may not deliver this task", "error": True}
    delivery.run_tool.assert_not_called()
    answered = asyncio.run(box._answer(json.dumps({"token": "right", "name": "open_pr"}).encode()))  # pyright: ignore[reportPrivateUsage]
    assert answered["error"] is False and json.loads(answered["text"])["result"] == "done"
    assert box.calls == ["open_pr: done"]
