# The delivery turn's toolbox and the SDE state around it: a call still running when its connection goes keeps the
# turn open until it is done, a wait counts only while it is the last call's answer, a session handed to a runner node
# delivers in code order, and a checkpoint of the code order carries nothing a version without the switch rejects.
from __future__ import annotations

import asyncio
import contextlib
import json
import threading
from pathlib import Path
from typing import Any
from unittest.mock import Mock

from agent_runtime.adapters.delivery import DeliveryWaiting
from agent_runtime.adapters.executor_cli.delivery_tools import DeliveryToolbox
from agent_runtime.adapters.executor_cli.sde import _State  # pyright: ignore[reportPrivateUsage]
from agent_runtime.app.config import parse_config
from tests.support.role_as_data import executor, raw


def toolbox(delivery: Mock) -> DeliveryToolbox:
    delivery.record.return_value = Mock(base_sha="", state="pr_open", pr_url="u", head_sha="h", bump="", ci="",
                                        merge_hold="", approval="", problem="", handback={}, notes=[])
    return DeliveryToolbox(delivery, Mock(work_key="k"), token="t", permissions=Mock(), approved=frozenset(),
                           is_interrupted=lambda: False, should_detach=lambda: False, unreviewed=lambda *_: "")


def state(**fields: Any) -> _State:
    return _State(stage="develop", workdir="/w", base_ref="main", requirements="r", **fields)


def request(name: str) -> bytes:
    return json.dumps({"token": "t", "name": name}).encode()


def test_a_call_whose_connection_went_holds_the_turn_open_until_it_is_done() -> None:
    entered, release = threading.Event(), threading.Event()

    def slow(*_: Any, **__: Any) -> tuple[str, None]:
        entered.set()
        release.wait(5)
        return "merged", None

    delivery = Mock()
    delivery.run_tool.side_effect = slow
    box = toolbox(delivery)

    async def turn() -> list[str]:
        async with box.serve("sess-drain"):
            answer = asyncio.ensure_future(box._answer(request("merge")))  # pyright: ignore[reportPrivateUsage]
            await asyncio.to_thread(entered.wait, 5)
            answer.cancel()  # the developer session died mid-call
            threading.Timer(0.2, release.set).start()
        return list(box.calls)

    assert asyncio.run(turn()) == ["merge: merged"]


def test_a_cancel_while_draining_still_waits_for_the_call() -> None:
    entered, release = threading.Event(), threading.Event()

    def slow(*_: Any, **__: Any) -> tuple[str, None]:
        entered.set()
        release.wait(5)
        return "merged", None

    delivery = Mock()
    delivery.run_tool.side_effect = slow
    box = toolbox(delivery)

    async def turn() -> None:
        async with box.serve("sess-drain-2"):
            answer = asyncio.ensure_future(box._answer(request("merge")))  # pyright: ignore[reportPrivateUsage]
            await asyncio.to_thread(entered.wait, 5)
            answer.cancel()

    async def main() -> list[str]:
        task = asyncio.ensure_future(turn())
        await asyncio.to_thread(entered.wait, 5)
        await asyncio.sleep(0.05)
        task.cancel()  # the worker stops the turn while it drains
        threading.Timer(0.2, release.set).start()
        with contextlib.suppress(asyncio.CancelledError):
            await task
        return list(box.calls)

    assert asyncio.run(main()) == ["merge: merged"]


def test_a_wait_counts_only_while_it_is_the_last_answer() -> None:
    delivery = Mock()
    wait = DeliveryWaiting("req-a", 60.0, "CI pending")
    delivery.run_tool.side_effect = [("waiting", wait), ("done", None), ("waiting", wait)]
    box = toolbox(delivery)
    box.call("wait_ci")
    assert box.waiting is wait
    box.call("open_pr")  # registers a request of its own; the next wait_ci names it
    assert box.waiting is None
    box.call("wait_ci")
    assert box.waiting is wait


def test_a_session_handed_to_a_runner_node_delivers_in_code_order(tmp_path: Path) -> None:
    (tmp_path / "checkout").mkdir()
    cfg = raw(tmp_path, tmp_path / "checkout")
    cfg["projects"]["demo"]["delivery"] = {"open_pr": True, "driver": "agent"}
    sde = executor(parse_config(cfg, base_dir=tmp_path), "sde")
    assert sde._agent_delivery is True  # pyright: ignore[reportPrivateUsage]
    session = Mock(executor_session_id="sde-1", checkpoint=state(runner_id="node-1").dump())
    assert sde.previous_owner(session, Mock())._agent_delivery is False  # pyright: ignore[reportPrivateUsage]


def test_a_code_order_checkpoint_has_no_delivery_token() -> None:
    assert "delivery_token" not in state().fields()
    agent = state(delivery_token="tok")
    assert agent.fields()["delivery_token"] == "tok"
    loaded = _State.load(agent.dump())
    assert loaded is not None and loaded.delivery_token == "tok"
    loaded = _State.load(state().dump())
    assert loaded is not None and loaded.delivery_token == ""
