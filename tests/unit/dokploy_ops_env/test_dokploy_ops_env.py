"""How the operations tools reach Dokploy: through the credential proxy when one is configured (Linux), with only the
local client token in the script's environment; the macOS keychain path stays as it was."""
import subprocess
from pathlib import Path

import pytest

from agent_runtime.adapters.executor_cli.steward_git import ToolError
from agent_runtime.app import ops_tools
from agent_runtime.app.ops_tools import DokployProxyClient, DokployTools, dokploy_environment


def test_with_a_proxy_the_script_gets_its_address_and_the_client_token_only(tmp_path: Path) -> None:
    token = tmp_path / "dokploy-proxy.token"
    token.write_text("client-123\n")
    token.chmod(0o400)
    proxy = DokployProxyClient(url="http://127.0.0.1:9200", token_file=str(token))
    base = {"PATH": "/bin", "DOKPLOY_ENV_FILE": "/somewhere", "DOKPLOY_API_TOKEN": "real", "GH_TOKEN": "gh"}
    env = dokploy_environment(base, proxy, platform="linux")
    assert env["DOKPLOY_BASE_URL"] == "http://127.0.0.1:9200"
    assert env["DOKPLOY_API_TOKEN"] == "client-123"
    assert "DOKPLOY_ENV_FILE" not in env and "GH_TOKEN" not in env


def test_on_macos_without_a_proxy_nothing_changes() -> None:
    base = {"PATH": "/bin", "DOKPLOY_ENV_FILE": "/somewhere", "DOKPLOY_BASE_URL": "https://flashflock.com"}
    env = dokploy_environment(base, None, platform="darwin")
    assert "DOKPLOY_ENV_FILE" not in env and "DOKPLOY_API_TOKEN" not in env
    assert env["DOKPLOY_BASE_URL"] == "https://flashflock.com"


def test_on_linux_without_a_proxy_the_tools_refuse(tmp_path: Path) -> None:
    with pytest.raises(ToolError, match="dokploy-proxy"):
        dokploy_environment({"PATH": "/bin"}, None, platform="linux")


def test_an_unreadable_client_token_is_a_tool_error(tmp_path: Path) -> None:
    proxy = DokployProxyClient(url="http://127.0.0.1:9200", token_file=str(tmp_path / "missing"))
    with pytest.raises(ToolError, match="client token"):
        dokploy_environment({}, proxy, platform="linux")


def test_the_tools_run_the_script_with_that_environment(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    token = tmp_path / "t"
    token.write_text("client-123\n")
    script = tmp_path / "dokploy-api.sh"
    script.write_text("")
    seen: list[tuple[list[str], dict[str, str]]] = []

    def run_command(argv, env, *, timeout, cwd):
        seen.append((list(argv), env))
        return subprocess.CompletedProcess(argv, 0, stdout="ok", stderr="")

    monkeypatch.setattr(ops_tools, "run_command", run_command)
    monkeypatch.setattr(ops_tools.sys, "platform", "linux")
    ops = DokployTools(script=str(script), workdir=str(tmp_path), staging=("staging",), timeout=5,
                       allowed=lambda: True, proxy=DokployProxyClient(url="http://127.0.0.1:9200",
                                                                      token_file=str(token)))
    assert ops.run(ops.plan("deployments", ["app-1"])) == "ok"
    argv, env = seen[0]
    assert argv == ["bash", str(script), "deployments", "app-1"]
    assert (env["DOKPLOY_BASE_URL"], env["DOKPLOY_API_TOKEN"]) == ("http://127.0.0.1:9200", "client-123")
    no_proxy = DokployTools(script=str(script), workdir=str(tmp_path), staging=("staging",), timeout=5,
                            allowed=lambda: True)
    with pytest.raises(ToolError, match="dokploy-proxy"):
        no_proxy.run(no_proxy.plan("deployments", ["app-1"]))
