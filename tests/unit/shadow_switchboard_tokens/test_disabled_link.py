"""A shadow hb ([switchboard] enabled = false) still takes the Switchboard tokens out of the environment its
executors and delivery checks inherit."""
from pathlib import Path

from agent_runtime.app.config import parse_switchboard_link
from agent_runtime.app.main import start_switchboard


def test_a_disabled_link_starts_nothing_and_drops_the_tokens() -> None:
    link = parse_switchboard_link({"enabled": False, "mode": "relay"}, base_dir=Path("."))
    env = {"SWITCHBOARD_RELAY_TOKEN": "prod-relay", "SWITCHBOARD_MCP_TOKEN": "prod-mcp",
           "SWITCHBOARD_GITHUB_TOKEN": "prod-gh", "PATH": "/bin"}
    assert start_switchboard(link, environ=env) is None
    assert env == {"PATH": "/bin"}
