from __future__ import annotations

import importlib.util
import stat
import tomllib
from pathlib import Path
from types import ModuleType

import pytest

SCRIPT = Path(__file__).resolve().parents[3] / "deploy" / "linux" / "make_config.py"

MAC = """\
[runtime]
db_path = "/Users/someone/workspace/runtime/repos/hibernaut/hibernaut.db"
max_concurrency = 5  # how many Inboxes run at once

[launchers.claude]
command = ["/opt/homebrew/bin/uv", "run", "/Users/someone/workspace/runtime/tools/x.py"]
helper = "/opt/homebrew/bin/gh"

[runner_pilot]
enabled = true

[projects.demo]
checkout = "/Users/someone"
max_concurrency = 1
"""


@pytest.fixture(scope="module")
def make_config() -> ModuleType:
    spec = importlib.util.spec_from_file_location("make_config", SCRIPT)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_convert_moves_paths_and_runtime_settings(make_config: ModuleType) -> None:
    out = make_config.convert(MAC, mac_home="/Users/someone", home="/home/hibernaut", max_concurrency=2)
    data = tomllib.loads(out)
    assert data["runtime"]["db_path"] == "/home/hibernaut/workspace/runtime/repos/hibernaut/hibernaut.db"
    assert data["runtime"]["max_concurrency"] == 2
    assert "# how many Inboxes run at once" in out
    assert data["launchers"]["claude"]["command"][:3] == [
        "/home/hibernaut/.local/bin/uv", "run", "/home/hibernaut/workspace/runtime/tools/x.py"]
    assert data["launchers"]["claude"]["helper"] == "/usr/bin/gh"
    assert data["runner_pilot"]["enabled"] is False
    assert data["projects"]["demo"] == {"checkout": "/home/hibernaut", "max_concurrency": 1}
    assert make_config.leftovers(out) == []


def test_leftover_macos_path_refuses_to_write(make_config: ModuleType, tmp_path: Path) -> None:
    source, target = tmp_path / "mac.toml", tmp_path / "linux.toml"
    source.write_text(MAC + '\n[extra]\napp = "/Applications/Thing.app"  # /Library/ in a comment is fine\n')
    assert make_config.main([str(source), str(target)]) == 1
    assert not target.exists()


def test_main_writes_owner_only_file(make_config: ModuleType, tmp_path: Path) -> None:
    source, target = tmp_path / "mac.toml", tmp_path / "linux.toml"
    source.write_text(MAC)
    assert make_config.main([str(source), str(target), "--max-concurrency", "3"]) == 0
    assert stat.S_IMODE(target.stat().st_mode) == 0o600
    assert tomllib.loads(target.read_text())["runtime"]["max_concurrency"] == 3
