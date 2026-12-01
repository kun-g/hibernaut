"""claude_gate.trust_folder: the worktree is marked trusted in Claude Code's config before an interactive session
starts, without losing anything else in that file."""
import json
import os
from pathlib import Path

from agent_runtime.adapters.executor_cli.claude_gate import claude_config_file, trust_folder


def test_grants_trust_and_keeps_the_rest_of_the_config(tmp_path: Path) -> None:
    config = tmp_path / ".claude.json"
    config.write_text(json.dumps({"hasCompletedOnboarding": True,
                                  "projects": {"/elsewhere": {"allowedTools": ["Read"]}}}))
    config.chmod(0o640)
    folder = tmp_path / "hb-task-1"
    folder.mkdir()
    assert trust_folder(config, folder) == "granted"
    data = json.loads(config.read_text())
    assert data["hasCompletedOnboarding"] is True
    assert data["projects"]["/elsewhere"] == {"allowedTools": ["Read"]}
    assert data["projects"][os.path.realpath(folder)] == {"hasTrustDialogAccepted": True}
    assert config.stat().st_mode & 0o777 == 0o640
    assert [p.name for p in tmp_path.iterdir() if p.name.endswith(".tmp")] == []


def test_an_existing_entry_keeps_its_fields(tmp_path: Path) -> None:
    folder = tmp_path / "wt"
    folder.mkdir()
    config = tmp_path / ".claude.json"
    config.write_text(json.dumps({"projects": {os.path.realpath(folder): {"allowedTools": ["Bash"]}}}))
    assert trust_folder(config, folder) == "granted"
    entry = json.loads(config.read_text())["projects"][os.path.realpath(folder)]
    assert entry == {"allowedTools": ["Bash"], "hasTrustDialogAccepted": True}


def test_already_trusted_is_left_untouched(tmp_path: Path) -> None:
    folder = tmp_path / "wt"
    folder.mkdir()
    config = tmp_path / ".claude.json"
    text = json.dumps({"projects": {os.path.realpath(folder): {"hasTrustDialogAccepted": True}}})
    config.write_text(text)
    assert trust_folder(config, folder) == "unchanged"
    assert config.read_text() == text


def test_a_missing_config_is_created_private(tmp_path: Path) -> None:
    folder = tmp_path / "wt"
    folder.mkdir()
    config = tmp_path / ".claude.json"
    assert trust_folder(config, folder) == "granted"
    assert json.loads(config.read_text())["projects"][os.path.realpath(folder)]["hasTrustDialogAccepted"] is True
    assert config.stat().st_mode & 0o777 == 0o600


def test_a_config_of_an_unknown_shape_is_not_rewritten(tmp_path: Path) -> None:
    config = tmp_path / ".claude.json"
    config.write_text(json.dumps({"projects": ["not", "a", "table"]}))
    assert trust_folder(config, tmp_path) == "refused"
    assert json.loads(config.read_text()) == {"projects": ["not", "a", "table"]}


def test_the_config_file_is_found_like_claude_code_finds_it(tmp_path: Path) -> None:
    home = str(tmp_path)
    assert claude_config_file({"HOME": home}) == tmp_path / ".claude.json"
    assert claude_config_file({"HOME": home, "CLAUDE_CODE_CUSTOM_OAUTH_URL": "x"}) == tmp_path / ".claude-custom-oauth.json"
    alt = tmp_path / "alt"
    alt.mkdir()
    assert claude_config_file({"HOME": home, "CLAUDE_CONFIG_DIR": str(alt)}) == alt / ".claude.json"
    (alt / ".config.json").write_text("{}")
    assert claude_config_file({"HOME": home, "CLAUDE_CONFIG_DIR": str(alt)}) == alt / ".config.json"
