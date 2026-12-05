# A node restarts onto newer code only while it runs nothing, takes no Run from the check until it exits, and tells the
# control host what code it runs; runtime_status lists that next to the host's own.
from __future__ import annotations

import asyncio
import subprocess
import threading
from typing import Any

import pytest

from agent_runtime.adapters.autonomous_node import AutonomousNodeDaemon
from agent_runtime.app.autonomous_node import parse_autonomous_node_config
from agent_runtime.app.node_update import NodeSeen, WithNodeVersions, follow_main, node_versions
from agent_runtime.core.models import Silent
from tests.support.autonomous_runner import autonomous_request


def test_an_idle_node_drains_and_takes_no_run_until_it_resumes() -> None:
    asyncio.run(_drain())


async def _drain() -> None:
    started, finish = threading.Event(), threading.Event()

    class Executor:
        async def execute(self, *_: Any) -> Silent:
            started.set()
            await asyncio.to_thread(finish.wait, 5)
            return Silent()

    daemon = AutonomousNodeDaemon(runner_id="node", max_concurrent=2, executors_by_project={"demo": {"sde": Executor()}})
    first = asyncio.create_task(daemon.run(autonomous_request()))
    try:
        assert await asyncio.to_thread(started.wait, 3)
        assert not daemon.try_drain()
        finish.set()
        assert (await first).status == "succeeded"

        assert daemon.try_drain()
        assert daemon.capabilities_sync().slots.available == 0
        refused = await daemon.run(autonomous_request("run_second"))
        assert (refused.status, refused.error_kind) == ("refused", "rate_limit")
        assert (refused.error_summary or "").startswith("slots_full")

        daemon.resume_accepting()
        assert daemon.capabilities_sync().slots.available == 2
        assert (await daemon.run(autonomous_request("run_third"))).status == "succeeded"
    finally:
        finish.set()
        await first
        daemon.close()


class _Node:
    def __init__(self, busy_checks: int) -> None:
        self.busy_checks = busy_checks
        self.drained = 0
        self.resumed = 0

    def try_drain(self) -> bool:
        if self.busy_checks:
            self.busy_checks -= 1
            return False
        self.drained += 1
        return True

    def resume_accepting(self) -> None:
        self.resumed += 1


class _Follower:
    def __init__(self, targets: list[str | None], fail_apply: int = 0) -> None:
        self.targets = targets
        self.fail_apply = fail_apply
        self.applied: list[str] = []

    def target(self, running: str, host: str | None) -> str | None:
        assert (running, host) == ("old", "new")
        return self.targets.pop(0) if self.targets else "new"

    def apply(self, target: str) -> None:
        if self.fail_apply:
            self.fail_apply -= 1
            raise subprocess.CalledProcessError(1, ["git", "checkout"])
        self.applied.append(target)


def _follow(node: _Node, follower: _Follower, stop: asyncio.Event | None = None) -> bool:
    async def go() -> bool:
        return await follow_main(node, follower, "old", host=lambda: "new",  # type: ignore[arg-type]
                                 interval=0.01, retry_interval=0.01, stop=stop or asyncio.Event())
    return asyncio.run(asyncio.wait_for(go(), 5))


def test_the_update_waits_for_the_runs_in_progress() -> None:
    node, follower = _Node(busy_checks=2), _Follower([None, "new"])
    assert _follow(node, follower)
    assert (node.drained, node.resumed, follower.applied) == (1, 0, ["new"])


def test_a_failed_checkout_takes_runs_again_and_tries_later() -> None:
    node, follower = _Node(busy_checks=0), _Follower(["new"], fail_apply=1)
    assert _follow(node, follower)
    assert (node.drained, node.resumed, follower.applied) == (2, 1, ["new"])


def test_a_stop_ends_the_loop_without_a_restart() -> None:
    stop = asyncio.Event()
    stop.set()
    assert not _follow(_Node(busy_checks=0), _Follower([]), stop)


def test_node_versions_compare_with_the_host_and_skip_nodes_without_a_commit() -> None:
    nodes = [
        NodeSeen("mm5-auto", True, {"hb_version": "7.3.0", "hb_commit": "a" * 40}),
        NodeSeen("codex-lab-auto", True, {"hb_version": "7.3.1", "hb_commit": "b" * 40}),
        NodeSeen("mbp-auto", False, {"machine": "mbp"}),
    ]
    lags = {"a" * 40: 3, "b" * 40: 0}
    seen = node_versions(nodes, host_commit="b" * 40, behind=lambda commit, host: lags[commit])
    assert seen["host"]["commit"] == "b" * 12
    assert seen["runners"] == [
        {"runner_id": "codex-lab-auto", "online": True, "version": "7.3.1", "commit": "b" * 12,
         "behind_host": False, "commits_behind": 0},
        {"runner_id": "mbp-auto", "online": False, "version": None, "commit": None,
         "behind_host": None, "commits_behind": None},
        {"runner_id": "mm5-auto", "online": True, "version": "7.3.0", "commit": "a" * 12,
         "behind_host": True, "commits_behind": 3},
    ]


def test_runtime_status_gains_the_nodes() -> None:
    class Reader:
        def report(self, *, hours: int, timer_runs: int) -> dict[str, Any]:
            return {"window": {"hours": hours}}

    report = WithNodeVersions(Reader(), lambda: {"runners": []}).report(hours=24, timer_runs=5)
    assert report == {"window": {"hours": 24}, "nodes": {"runners": []}}


RAW: dict[str, Any] = {
    "runner": {"runner_id": "n", "state_dir": "state"},
    "relay": {"url": "ws://127.0.0.1:8780/ws/runner", "token_file": "t"},
    "hibernaut": {"config_path": "hb.toml"},
}


def test_update_is_optional_and_checked(tmp_path: Any) -> None:
    assert parse_autonomous_node_config(RAW, base_dir=tmp_path).update.mode == "off"
    parsed = parse_autonomous_node_config({**RAW, "update": {"mode": "pull", "interval_seconds": 120}}, base_dir=tmp_path)
    assert (parsed.update.mode, parsed.update.interval_seconds) == ("pull", 120.0)
    for bad in ({"mode": "always"}, {"interval_seconds": 5}, {"mode": "pull", "when": "idle"}):
        with pytest.raises(ValueError):
            parse_autonomous_node_config({**RAW, "update": bad}, base_dir=tmp_path)


def test_the_hub_tells_each_node_its_own_code_and_the_node_reports_its_own(tmp_path: Any) -> None:
    from runner.registry import WorkspaceAffinityStore
    from runner.transport.relay_client import RunnerRelayAgent
    from runner.transport.relay_hub import RunnerRelayHub

    async def go() -> None:
        affinity = WorkspaceAffinityStore(tmp_path / "runner.db")
        hub = RunnerRelayHub(shared_token="t", affinity=affinity)
        hub.host_labels = {"hb_version": "7.4.0", "hb_commit": "c" * 40}
        host, port = await hub.start()
        node = AutonomousNodeDaemon(runner_id="mbp", max_concurrent=1, executors_by_project={"demo": {}},
                                    labels={"hb_version": "7.3.0", "hb_commit": "a" * 40})
        agent = RunnerRelayAgent(daemon=node, hub_url=f"ws://{host}:{port}/ws/runner", token="t")
        try:
            await agent.start()
            await agent.wait_connected()
            assert agent.host_labels == {"hb_version": "7.4.0", "hb_commit": "c" * 40}
            rec = hub.registry.get("mbp")
            assert rec is not None and rec.capabilities.labels["hb_commit"] == "a" * 40
        finally:
            await agent.stop()
            node.close()
            await hub.stop()
            affinity.close()

    asyncio.run(asyncio.wait_for(go(), 10))
