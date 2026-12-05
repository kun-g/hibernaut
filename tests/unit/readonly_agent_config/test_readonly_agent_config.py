from typing import Any

import pytest

from agent_runtime.app.config import parse_config


def _raw(executor: dict[str, Any]) -> dict[str, Any]:
    return {
        "runtime": {"default_executor": "remote-claude", "db_path": "/tmp/hb-test.db"},
        "projects": {"demo": {"inbox_id": "demo:main", "repo": "kun-g/demo", "checkout": "/tmp/demo-repo"}},
        "executors": {"remote-claude": executor},
    }


def test_a_readonly_agent_is_workspace_free_and_keeps_its_command():
    config = parse_config(_raw({"readonly": True, "command": "/opt/bin/claude", "timeout_seconds": 600,
                                "max_concurrency": 1}))
    template = config.executors["remote-claude"]
    assert template.readonly and template.command == "/opt/bin/claude" and template.timeout_seconds == 600
    assert "remote-claude" in config.workspace_free


@pytest.mark.parametrize("extra", [{"args": ["--tools", "Bash"]}, {"env": {"X": "1"}}, {"workspace": "managed"},
                                   {"resume_args": []}, {"orca_agent": "claude"}])
def test_launch_settings_are_not_configurable(extra: dict[str, Any]):
    with pytest.raises(ValueError, match="remote-claude"):
        parse_config(_raw({"readonly": True, "command": "/opt/bin/claude", **extra}))


@pytest.mark.parametrize("executor", [{"readonly": True, "command": "claude"}, {"readonly": "yes", "command": "/c"}])
def test_command_must_be_absolute_and_the_flag_a_boolean(executor: dict[str, Any]):
    with pytest.raises(ValueError, match="remote-claude"):
        parse_config(_raw(executor))


def test_an_ordinary_cli_is_not_readonly():
    assert not parse_config(_raw({"command": "claude"})).executors["remote-claude"].readonly
