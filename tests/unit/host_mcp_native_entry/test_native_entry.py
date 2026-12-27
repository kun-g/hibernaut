# native_entry_exists reads the clients' own MCP configuration, not their version-dependent mcp get prose.
# install must leave an existing name alone, install a free name, and refuse any configuration it cannot understand.
from __future__ import annotations

import json
import os
from pathlib import Path

import pytest

from agent_runtime.adapters.executor_cli import host_mcp
from agent_runtime.adapters.executor_cli.host_mcp import install, native_entry_exists
from agent_runtime.adapters.host_mcp import entry

ALIAS = "hb_scys"


def isolated_env(tmp_path: Path) -> tuple[dict[str, str], Path, Path]:
    home = tmp_path / "home"
    claude = tmp_path / "claude"
    codex = tmp_path / "codex"
    for directory in (home, claude, codex):
        directory.mkdir()
    env = {"HOME": str(home), "CLAUDE_CONFIG_DIR": str(claude), "CODEX_HOME": str(codex)}
    return env, claude / ".claude.json", codex / "config.toml"


def claude_config(config: Path, *, user: dict[str, object] | None = None,
                  local: dict[str, object] | None = None, cwd: Path | None = None) -> None:
    data: dict[str, object] = {}
    if user is not None:
        data["mcpServers"] = user
    if local is not None and cwd is not None:
        data["projects"] = {os.path.realpath(cwd): {"mcpServers": local}}
    config.write_text(json.dumps(data), encoding="utf-8")


def test_claude_missing_configuration_is_absent(tmp_path):
    env, config, _ = isolated_env(tmp_path)
    cwd = tmp_path / "project"
    cwd.mkdir()
    assert not config.exists()
    assert native_entry_exists("claude", ALIAS, cwd, env) is False


def test_claude_user_scope_entry_exists(tmp_path):
    env, config, _ = isolated_env(tmp_path)
    cwd = tmp_path / "project"
    cwd.mkdir()
    claude_config(config, user={ALIAS: {"command": "/usr/bin/true", "args": []}})
    assert native_entry_exists("claude", ALIAS, cwd, env) is True
    assert native_entry_exists("claude", "other", cwd, env) is False


def test_claude_local_scope_entry_uses_the_resolved_project(tmp_path):
    env, config, _ = isolated_env(tmp_path)
    cwd = tmp_path / "project"
    cwd.mkdir()
    claude_config(config, local={ALIAS: {"command": "/usr/bin/true", "args": []}}, cwd=cwd)
    assert native_entry_exists("claude", ALIAS, cwd, env) is True
    config.write_text(json.dumps({"projects": {str(cwd): {"mcpServers": {ALIAS: {}}}}}), encoding="utf-8")
    assert native_entry_exists("claude", ALIAS, cwd, env) is (os.path.realpath(cwd) == str(cwd))


def test_claude_project_scope_entry_is_found_in_an_ancestor(tmp_path):
    env, _, _ = isolated_env(tmp_path)
    root = tmp_path / "repo"
    cwd = root / "src" / "nested"
    cwd.mkdir(parents=True)
    (root / ".mcp.json").write_text(json.dumps({"mcpServers": {ALIAS: {"command": "/usr/bin/true"}}}),
                                    encoding="utf-8")
    assert native_entry_exists("claude", ALIAS, cwd, env) is True
    assert native_entry_exists("claude", "other", cwd, env) is False


def test_claude_unreadable_or_unknown_shape_is_refused(tmp_path):
    env, config, _ = isolated_env(tmp_path)
    cwd = tmp_path / "project"
    cwd.mkdir()
    shapes = [
        "{broken",
        "[]",
        json.dumps({"mcpServers": []}),
        json.dumps({"projects": []}),
        json.dumps({"projects": {os.path.realpath(cwd): {"mcpServers": []}}}),
    ]
    for content in shapes:
        config.write_text(content, encoding="utf-8")
        with pytest.raises(ValueError, match="could not inspect"):
            native_entry_exists("claude", ALIAS, cwd, env)


@pytest.mark.parametrize("content", ["{broken", "[]", json.dumps({"mcpServers": []})])
def test_claude_unknown_project_config_is_refused(tmp_path, content):
    env, _, _ = isolated_env(tmp_path)
    cwd = tmp_path / "repo"
    cwd.mkdir()
    (cwd / ".mcp.json").write_text(content, encoding="utf-8")
    with pytest.raises(ValueError, match="could not inspect"):
        native_entry_exists("claude", ALIAS, cwd, env)


def test_codex_missing_configuration_is_absent(tmp_path):
    env, _, config = isolated_env(tmp_path)
    assert not config.exists()
    assert native_entry_exists("codex", ALIAS, tmp_path, env) is False


def test_codex_entry_exists_in_config_toml(tmp_path):
    env, _, config = isolated_env(tmp_path)
    config.write_text(f'[mcp_servers.{ALIAS}]\ncommand = "/usr/bin/true"\n', encoding="utf-8")
    assert native_entry_exists("codex", ALIAS, tmp_path, env) is True
    assert native_entry_exists("codex", "other", tmp_path, env) is False


@pytest.mark.parametrize("content", ["[broken\n", 'mcp_servers = "bad"\n', "mcp_servers = []\n"])
def test_codex_unreadable_or_unknown_shape_is_refused(tmp_path, content):
    env, _, config = isolated_env(tmp_path)
    config.write_text(content, encoding="utf-8")
    with pytest.raises(ValueError, match="could not inspect"):
        native_entry_exists("codex", ALIAS, tmp_path, env)


@pytest.fixture
def profile(tmp_path):
    path = tmp_path / "profile"
    path.mkdir()
    path.chmod(0o700)
    return path


def install_case(tmp_path, monkeypatch, client: str) -> tuple[list[list[str]], Path]:
    env, claude_config_path, codex_config_path = isolated_env(tmp_path)
    clients: list[list[str]] = []
    monkeypatch.chdir(tmp_path)
    for key, value in env.items():
        monkeypatch.setenv(key, value)

    def fake_run(command: list[str], **kwargs: object) -> None:
        clients.append(list(command))

    monkeypatch.setattr(host_mcp.subprocess, "run", fake_run)
    config = claude_config_path if client == "claude" else codex_config_path
    return clients, config


@pytest.mark.parametrize("client", ["claude", "codex"])
def test_install_refuses_an_existing_entry_without_replacing_it(tmp_path, monkeypatch, profile, client):
    clients, config = install_case(tmp_path, monkeypatch, client)
    if client == "claude":
        config.write_text(json.dumps({"projects": {os.path.realpath(tmp_path): {
            "mcpServers": {ALIAS: {"command": "/usr/bin/true", "args": []}}}}}), encoding="utf-8")
    else:
        config.write_text(f'[mcp_servers.{ALIAS}]\ncommand = "/usr/bin/true"\n', encoding="utf-8")
    before = config.read_text(encoding="utf-8")
    with pytest.raises(ValueError, match="already registered"):
        install(profile, client, ALIAS)
    assert config.read_text(encoding="utf-8") == before
    assert clients == []


@pytest.mark.parametrize("client", ["claude", "codex"])
def test_install_adds_a_free_name(tmp_path, monkeypatch, profile, client):
    clients, config = install_case(tmp_path, monkeypatch, client)
    assert not config.exists()
    install(profile, client, ALIAS)
    spec = entry(profile, "scys")
    expected = ["mcp", "add-json", "--scope", "local", ALIAS, json.dumps(spec)]
    if client == "codex":
        expected = ["mcp", "add", ALIAS, "--", spec["command"], *spec["args"]]
    assert clients == [[client, *expected]]
    assert not config.exists()


@pytest.mark.parametrize(("client", "content"), [
    ("claude", "{broken"),
    ("claude", json.dumps({"mcpServers": []})),
    ("codex", "[broken\n"),
    ("codex", 'mcp_servers = "bad"\n'),
])
def test_install_refuses_configuration_it_cannot_understand(tmp_path, monkeypatch, profile, client, content):
    clients, config = install_case(tmp_path, monkeypatch, client)
    config.write_text(content, encoding="utf-8")
    with pytest.raises(ValueError, match="could not inspect"):
        install(profile, client, ALIAS)
    assert config.read_text(encoding="utf-8") == content
    assert clients == []
