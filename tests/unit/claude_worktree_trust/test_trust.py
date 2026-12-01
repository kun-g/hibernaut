"""claude_gate.trust_folder: the worktree is marked trusted in Claude Code's config before an interactive session
starts, without losing anything else in that file."""
import json
import os
from pathlib import Path

import threading
import time

import pytest

from agent_runtime.adapters.executor_cli.claude_gate import (
    LOCK_STALE_SECONDS,
    ConfigLockBusy,
    claude_config_file,
    config_lock,
    trust_folder,
)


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


def _claude_save(config: Path, key: str) -> None:
    # What a running Claude Code does when it saves: take <config>.lock, read the file again, add its change, write.
    with config_lock(config):
        data = json.loads(config.read_text())
        time.sleep(0.001)
        data[key] = True
        tmp = config.with_name(f"{config.name}.claude-{threading.get_ident()}")
        tmp.write_text(json.dumps(data))
        os.replace(tmp, config)


def test_concurrent_writers_lose_no_key(tmp_path: Path) -> None:
    config = tmp_path / ".claude.json"
    config.write_text(json.dumps({"projects": {}}))
    folders = [tmp_path / f"hb-task-{n}" for n in range(12)]
    for folder in folders:
        folder.mkdir()
    threads = [threading.Thread(target=trust_folder, args=(config, f)) for f in folders]
    threads += [threading.Thread(target=_claude_save, args=(config, f"claude-{n}")) for n in range(12)]
    for t in threads:
        t.start()
    for t in threads:
        t.join(timeout=30)
    data = json.loads(config.read_text())
    assert all(data["projects"][os.path.realpath(f)]["hasTrustDialogAccepted"] is True for f in folders)
    assert all(data[f"claude-{n}"] is True for n in range(12))
    assert not (tmp_path / ".claude.json.lock").exists()


def test_a_held_lock_is_waited_for_and_the_holders_write_is_kept(tmp_path: Path) -> None:
    config = tmp_path / ".claude.json"
    config.write_text(json.dumps({"projects": {}}))
    folder = tmp_path / "hb-task-1"
    folder.mkdir()
    lock = tmp_path / ".claude.json.lock"
    lock.mkdir()
    done: list[str] = []
    worker = threading.Thread(target=lambda: done.append(trust_folder(config, folder)))
    worker.start()
    time.sleep(0.3)
    assert done == []
    # The holder (Claude Code) writes while it holds the lock, then releases it.
    config.write_text(json.dumps({"projects": {}, "numStartups": 7}))
    os.rmdir(lock)
    worker.join(timeout=10)
    assert done == ["granted"]
    data = json.loads(config.read_text())
    assert data["numStartups"] == 7 and data["projects"][os.path.realpath(folder)]["hasTrustDialogAccepted"] is True


def test_a_stale_lock_is_taken_over(tmp_path: Path) -> None:
    config = tmp_path / ".claude.json"
    config.write_text("{}")
    lock = tmp_path / ".claude.json.lock"
    lock.mkdir()
    old = time.time() - LOCK_STALE_SECONDS - 5
    os.utime(lock, (old, old))
    assert trust_folder(config, tmp_path, timeout=1) == "granted"
    assert not lock.exists()


def test_a_busy_lock_gives_up_without_writing(tmp_path: Path) -> None:
    config = tmp_path / ".claude.json"
    config.write_text("{}")
    (tmp_path / ".claude.json.lock").mkdir()
    with pytest.raises(ConfigLockBusy):
        trust_folder(config, tmp_path, timeout=0.2)
    assert config.read_text() == "{}"
