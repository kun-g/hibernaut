# A node's SDE delivers by the project's delivery on the control host, sent with each Run; the node adds only the remote
# of its checkout and its git and gh programs. A host that sends nothing leaves the node to its own table, and settings
# this node cannot read refuse the Run.
import asyncio
import logging

import pytest

from agent_runtime.adapters import autonomous_protocol
from agent_runtime.adapters.autonomous_bridge import AutonomousRunnerBridge
from agent_runtime.adapters.executor_cli.sde import SDEExecutor
from agent_runtime.app.autonomous_node import AutonomousNodeServiceConfig, _build_daemon
from agent_runtime.app.bootstrap import RelayRunnerHandle
from agent_runtime.app.config import parse_config
from agent_runtime.core.models import Emit, Event, Silent
from tests.support.autonomous_runner import FakeHubCaps, FakePermissions
from tests.support.sde_executor import make_base_repo
from tests.unit.runner_autonomous.hub_config.test_hub_config import _base_hb_raw

HOST_DELIVERY = {
    "open_pr": True, "auto_merge": True, "driver": "agent", "merge_method": "rebase", "issue_link": "closes",
    "version_file": "src/demo/__init__.py", "checks": [["uv", "run", "pytest"]], "max_handbacks": 1,
    "gh_command": "/host/gh", "git_command": "/host/git",
}
NODE_TOML = """
[projects.demo]
repo = "kun-g/demo"
inbox_id = "demo:main"
checkout = "{checkout}"
worktree_backend = "git"
terminal_backend = "none"

[projects.demo.delivery]
open_pr = true
auto_merge = false
checks = [["/node/uv", "run", "pytest"]]
version_file = "VERSION.py"
remote = "upstream"
gh_command = "/node/gh"
git_command = "/node/git"

[executors.sde]
role = "sde"
interactive = false
review = false
"""


def _run(tmp_path, monkeypatch, *, host_delivery=HOST_DELIVERY, old_host=False):
    seen = []

    async def record(self, events, session, caps):
        seen.append((self._delivery.config if self._delivery is not None else None, self._agent_delivery))
        return Silent()

    monkeypatch.setattr(SDEExecutor, "execute", record)
    raw = _base_hb_raw()
    raw["runner"]["affinity_db_path"] = str(tmp_path / "affinity.db")
    raw["executors"]["sde"]["interactive"] = False
    if host_delivery is not None:
        raw["projects"]["demo"]["delivery"] = dict(host_delivery)
    host = parse_config(raw)
    (tmp_path / "node").mkdir()
    node_hb = tmp_path / "node" / "hibernaut.toml"
    node_hb.write_text(NODE_TOML.format(checkout=make_base_repo(tmp_path / "node")))
    node, db, _readonly = _build_daemon(AutonomousNodeServiceConfig(
        runner_id="mbp-auto", max_concurrent=1, worktree_backend="git", interactive_surface="none",
        state_dir=tmp_path / "node" / "state", labels={}, relay_url="", token_file=tmp_path / "unused", ca_file=None,
        hibernaut_config_path=node_hb, projects=(), roles=(), executors=("sde",),
    ))

    async def go():
        runner = RelayRunnerHandle(host, {host.runner.token_env: "x" * 32})
        runner.attach_host_autonomous_node(node)
        bridge = (AutonomousRunnerBridge(runner=runner._port, executor_id="sde", project_key="demo") if old_host
                  else runner.autonomous_bridge("sde", host.projects["demo"]))
        assert bridge is not None
        try:
            event = Event(inbox_id="demo:main", source="test", external_id="1", payload={"text": "add a check"})
            return await bridge.execute([event], None, FakeHubCaps(FakePermissions({})))
        finally:
            await runner.stop()

    try:
        return asyncio.run(go()), seen
    finally:
        node.close()
        db.close()


def test_node_delivers_by_the_hosts_settings_with_its_own_programs(tmp_path, monkeypatch, caplog):
    caplog.set_level(logging.INFO, logger="agent_runtime.autonomous_node")
    outcome, seen = _run(tmp_path, monkeypatch)
    assert isinstance(outcome, Silent), outcome
    [(config, agent)] = seen
    print(config)
    assert agent is True
    assert (config.driver, config.open_pr, config.auto_merge, config.merge_method, config.issue_link) == (
        "agent", True, True, "rebase", "closes")
    assert (config.version_file, config.checks, config.max_handbacks, config.repo) == (
        "src/demo/__init__.py", (("uv", "run", "pytest"),), 1, "kun-g/demo")
    assert (config.remote, config.git_command, config.gh_command) == ("upstream", "/node/git", "/node/gh")
    # The node says at start which of its own keys the host's settings replace.
    [line] = [r.getMessage() for r in caplog.records if "projects.demo.delivery" in r.getMessage()]
    print(line)
    assert "version_file, checks follow the control host" in line


def test_a_project_without_delivery_on_the_host_has_none_on_the_node(tmp_path, monkeypatch):
    outcome, seen = _run(tmp_path, monkeypatch, host_delivery=None)
    assert isinstance(outcome, Silent), outcome
    assert seen == [(None, False)]


def test_a_host_that_sends_no_delivery_leaves_the_node_to_its_own(tmp_path, monkeypatch):
    outcome, seen = _run(tmp_path, monkeypatch, old_host=True)
    assert isinstance(outcome, Silent), outcome
    [(config, agent)] = seen
    assert (agent, config.driver, config.auto_merge, config.checks, config.version_file) == (
        False, "", False, (("/node/uv", "run", "pytest"),), "VERSION.py")


@pytest.mark.parametrize(("extra", "reason"), [
    ({"future_gate": True}, "unknown key(s) future_gate"),
    ({"remote": "origin"}, "sends remote, which each node sets for itself"),
])
def test_settings_this_node_cannot_use_refuse_the_run(tmp_path, monkeypatch, extra, reason):
    sent = autonomous_protocol.delivery_settings
    monkeypatch.setattr(autonomous_protocol, "delivery_settings", lambda config: {**sent(config), **extra})
    outcome, seen = _run(tmp_path, monkeypatch)
    assert seen == []
    assert isinstance(outcome, Emit) and outcome.status == "failed", outcome
    print(outcome.messages[0])
    assert reason in outcome.messages[0] and "update this node" in outcome.messages[0]
