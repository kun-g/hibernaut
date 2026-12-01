# [runner.local] max_concurrent sets this host's slots; [runtime] max_concurrency is its old name for one release.
import logging

import pytest

from agent_runtime.app.config import parse_config

CONFIG_LOGGER = "agent_runtime.app.config"


def _parse(**sections):
    return parse_config({"executors": {"claude": {"command": "claude"}}, **sections})


def test_this_hosts_slots_come_from_runner_local(caplog: pytest.LogCaptureFixture):
    with caplog.at_level(logging.WARNING, CONFIG_LOGGER):
        cfg = _parse(runner={"local": {"max_concurrent": 3}})
    assert cfg.runtime.max_concurrency == 3
    assert caplog.records == []


def test_runner_local_needs_no_other_runner_setting():
    cfg = _parse(runner={"local": {"max_concurrent": 2}})
    assert cfg.runtime.max_concurrency == 2 and not cfg.runner.enabled


def test_the_old_name_still_works_and_says_so(caplog: pytest.LogCaptureFixture):
    with caplog.at_level(logging.WARNING, CONFIG_LOGGER):
        cfg = _parse(runtime={"max_concurrency": 2})
    assert cfg.runtime.max_concurrency == 2
    assert ["[runner.local] max_concurrent" in r.getMessage() for r in caplog.records] == [True]


def test_without_either_this_host_has_four_slots(caplog: pytest.LogCaptureFixture):
    with caplog.at_level(logging.WARNING, CONFIG_LOGGER):
        assert _parse().runtime.max_concurrency == 4
    assert caplog.records == []


@pytest.mark.parametrize(
    ("sections", "message"),
    [
        ({"runner": {"local": {"max_concurrent": 2}}, "runtime": {"max_concurrency": 2}}, "keep only"),
        ({"runner": {"local": {"max_concurrent": 0}}}, "integer of at least 1"),
        ({"runner": {"local": {"max_concurrent": True}}}, "integer of at least 1"),
        ({"runner": {"local": {"max_concurrent": "2"}}}, "integer of at least 1"),
        ({"runner": {"local": {"slots": 2}}}, "unknown keys: slots"),
        ({"runner": {"local": 2}}, "must be a table"),
    ],
)
def test_unusable_local_slots_are_refused(sections, message):
    with pytest.raises(ValueError, match=message):
        _parse(**sections)


def test_a_remote_executors_limit_is_not_capped_by_this_hosts_slots(caplog: pytest.LogCaptureFixture):
    with caplog.at_level(logging.WARNING, CONFIG_LOGGER):
        _parse(executors={"claude": {"command": "claude", "max_concurrency": 3},
                          "remote-claude": {"command": "/usr/bin/false", "max_concurrency": 5}},
               runner={"enabled": True, "mode": "relay", "listen_port": 0, "token_file": "/tmp/t",
                       "executors": ["remote-claude"], "local": {"max_concurrent": 2}})
    assert [r.getMessage().split(" = ")[0] for r in caplog.records] == ["executors.claude.max_concurrency"]


def test_project_limits_are_not_said_to_be_capped_when_runs_may_go_to_relay_nodes(caplog: pytest.LogCaptureFixture):
    with caplog.at_level(logging.WARNING, CONFIG_LOGGER):
        _parse(executors={"claude": {"command": "claude"},
                          "remote-claude": {"command": "/usr/bin/false", "max_concurrency": 2}},
               agents={"ro-alias": {"executor": "remote-claude", "max_concurrency": 3}},
               projects={"a": {"inbox_id": "proj:a", "repo": "o/r", "checkout": "/tmp/x", "max_concurrency": 5}},
               runner={"enabled": True, "mode": "relay", "listen_port": 0, "token_file": "/tmp/t",
                       "executors": ["remote-claude"], "local": {"max_concurrent": 2}})
    # The alias is not sent to the nodes, so this host caps it; the project's Runs may run on the nodes too.
    assert [r.getMessage().split(" = ")[0] for r in caplog.records] == ["agents.ro-alias.max_concurrency"]


def test_a_driver_whose_alias_goes_to_relay_nodes_is_not_said_to_be_capped(caplog: pytest.LogCaptureFixture):
    with caplog.at_level(logging.WARNING, CONFIG_LOGGER):
        _parse(executors={"claude": {"command": "claude"}, "cli": {"command": "claude", "max_concurrency": 3}},
               agents={"alias": {"executor": "cli", "max_concurrency": 1}},
               runner={"enabled": True, "mode": "relay", "listen_port": 0, "token_file": "/tmp/t",
                       "executors": ["alias"], "local": {"max_concurrent": 1}})
    assert [r.getMessage() for r in caplog.records] == []


_RELAY = {"enabled": True, "mode": "relay", "listen_port": 0, "token_file": "/tmp/t"}


def test_every_agent_sent_to_relay_nodes_needs_its_own_limit():
    # Node capacity is not known when the pool admits a Run: the limit bounds how many wait for a node or a fallback.
    executors = {"claude": {"command": "claude"}, "remote-claude": {"command": "/usr/bin/false"}}
    with pytest.raises(ValueError, match=r"remote-claude.*max_concurrency"):
        _parse(executors=executors, runner={**_RELAY, "executors": ["remote-claude"]})
    executors["remote-claude"]["max_concurrency"] = 2
    assert _parse(executors=executors, runner={**_RELAY, "executors": ["remote-claude"]}).runner.executors == (
        "remote-claude",)
    with pytest.raises(ValueError, match=r"ro-alias.*max_concurrency"):
        _parse(executors=executors, agents={"ro-alias": {"executor": "remote-claude"}},
               runner={**_RELAY, "executors": ["ro-alias"]})
    _parse(executors=executors, agents={"ro-alias": {"executor": "remote-claude", "max_concurrency": 1}},
           runner={**_RELAY, "executors": ["ro-alias"]})
    # in_process Runs execute on this host and take its slots: no limit needed.
    _parse(runner={"enabled": True, "mode": "in_process", "executors": ["claude"], "allow_tools": ["Bash"]})


def test_productions_shape_keeps_its_limit_when_an_agent_table_describes_the_executor():
    # Production: [executors.remote-claude] max_concurrency = 2 and [agents.remote-claude] adding only a description.
    from agent_runtime.app.config import remote_agent_limits

    cfg = _parse(executors={"claude": {"command": "claude"},
                            "remote-claude": {"command": "/usr/bin/false", "max_concurrency": 2}},
                 agents={"remote-claude": {"executor": "remote-claude", "description": "只读仓库查询"}},
                 runner={**_RELAY, "executors": ["remote-claude"]})
    assert remote_agent_limits(cfg) == {"remote-claude": 2}
