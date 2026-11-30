import json
import sys
from unittest.mock import patch

from agent_runtime.adapters.executor_cli.host_mcp import injected_args


def inject(client, args, tmp_path, *, occupied=False):
    tmp_path.chmod(0o700)
    (tmp_path / "registry.json").write_text('{"scys":{"name":"hb_scys"}}')
    with patch("agent_runtime.adapters.executor_cli.host_mcp.native_entry_exists", return_value=occupied):
        return injected_args(tmp_path, client, args, tmp_path, {})


def test_merge_claude_config_file_preserves_other_servers_and_policy(tmp_path):
    existing = {"mcpServers": {"other": {"command": sys.executable, "args": []}}}
    config = tmp_path / "existing.json"
    config.write_text(json.dumps(existing))
    args = ["-p", "--strict-mcp-config", "--mcp-config", config.name, "--permission-mode", "default", "{prompt}"]
    merged = inject("claude", args, tmp_path)
    assert merged.count("--mcp-config") == 1
    assert json.loads(merged[3])["mcpServers"]["hb_scys"]["args"][-1] == "scys"
    assert merged[:3] + merged[4:] == args
    assert json.loads(config.read_text()) == existing


def test_same_name_in_launch_config_is_preserved(tmp_path):
    args = ["-p", "--mcp-config", '{"mcpServers":{"hb_scys":{"command":"existing"}}}']
    assert inject("claude", args, tmp_path) == args
    args = ["-c", 'mcp_servers.hb_scys.command="existing"', "exec"]
    assert inject("codex", args, tmp_path) == args


def test_persisted_name_wins(tmp_path):
    assert inject("codex", ["exec"], tmp_path, occupied=True) == ["exec"]
    assert inject("claude", ["-p"], tmp_path, occupied=True) == ["-p"]
