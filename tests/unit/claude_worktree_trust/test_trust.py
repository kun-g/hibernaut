"""claude_gate.trust_folder: the worktree is marked trusted in Claude Code's config before an interactive session
starts, without losing anything else in that file."""
import json
import os
import threading
import time
from pathlib import Path

import pytest

from agent_runtime.adapters.executor_cli import claude_gate
from agent_runtime.adapters.executor_cli.claude_gate import (
    LOCK_STALE_SECONDS,
    ConfigLockBusy,
    ConfigLockLost,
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


def test_a_folder_reached_through_a_symbolic_link_is_refused(tmp_path: Path) -> None:
    config = tmp_path / ".claude.json"
    config.write_text("{}")
    target = tmp_path / "elsewhere"
    target.mkdir()
    link = tmp_path / "hb-task-1"
    link.symlink_to(target)
    result = trust_folder(config, link)
    assert result.startswith("refused") and str(target) in result
    assert config.read_text() == "{}"


def _take_over(lock: Path) -> None:
    # Another writer found the lock stale, removed it and made its own.
    os.rmdir(lock)
    os.mkdir(lock)


def test_a_lock_lost_before_the_write_writes_nothing_and_keeps_the_new_holders_lock(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    config = tmp_path / ".claude.json"
    config.write_text("{}")
    folder = tmp_path / "hb-task-1"
    folder.mkdir()
    lock = tmp_path / ".claude.json.lock"
    chmod = os.chmod

    def chmod_then_lose(path: Path, mode: int) -> None:
        chmod(path, mode)
        _take_over(lock)

    monkeypatch.setattr(claude_gate.os, "chmod", chmod_then_lose)
    with pytest.raises(ConfigLockLost):
        trust_folder(config, folder)
    monkeypatch.undo()
    assert config.read_text() == "{}"
    assert lock.is_dir()
    assert [p.name for p in tmp_path.iterdir() if p.name.endswith(".tmp")] == []


def test_a_lock_someone_else_holds_now_is_not_removed_on_release(tmp_path: Path) -> None:
    config = tmp_path / ".claude.json"
    lock = tmp_path / ".claude.json.lock"
    with config_lock(config) as held:
        assert held.owned()
        _take_over(lock)
        assert not held.owned()
        assert not held.renew()
    assert lock.is_dir()


def test_a_lock_whose_mtime_another_writer_set_is_not_owned(tmp_path: Path) -> None:
    config = tmp_path / ".claude.json"
    lock = tmp_path / ".claude.json.lock"
    with config_lock(config) as held:
        os.utime(lock, ns=(1_000_000_000, 1_000_000_000))
        assert not held.owned()
    assert lock.is_dir()


def test_the_lock_is_renewed_while_held(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(claude_gate, "LOCK_RENEW_SECONDS", 0.05)
    config = tmp_path / ".claude.json"
    lock = tmp_path / ".claude.json.lock"
    with config_lock(config) as held:
        first = lock.stat().st_mtime_ns
        time.sleep(0.3)
        assert lock.stat().st_mtime_ns > first
        assert held.owned()
    assert not lock.exists()


def test_a_stale_lock_that_cannot_be_removed_ends_at_the_deadline_with_a_warning(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    config = tmp_path / ".claude.json"
    config.write_text("{}")
    folder = tmp_path / "hb-task-1"
    folder.mkdir()
    lock = tmp_path / ".claude.json.lock"
    lock.mkdir()
    (lock / "pinned").write_text("")  # rmdir of a non-empty directory fails
    old = time.time() - LOCK_STALE_SECONDS - 5
    os.utime(lock, (old, old))
    started = time.monotonic()
    with pytest.raises(ConfigLockBusy):
        trust_folder(config, folder, timeout=0.3)
    assert time.monotonic() - started < 2
    claude_gate._trust({"HOME": str(tmp_path)}, folder, timeout=0.3)  # pyright: ignore[reportPrivateUsage]
    assert "WARNING" in capsys.readouterr().err
    assert config.read_text() == "{}"
