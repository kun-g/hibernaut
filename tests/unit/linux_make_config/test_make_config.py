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

[switchboard]
enabled = true
mode = "relay"

[gdrive]
proxy_url = "http://127.0.0.1:9100"
enabled = true

[[timers]]
name = "idle-work"
interval_seconds = 180

[[timers]]
name = "look-around"
enabled = true
interval_seconds = 86400
"""


@pytest.fixture(scope="module")
def make_config() -> ModuleType:
    spec = importlib.util.spec_from_file_location("make_config", SCRIPT)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def no_hb_env(tmp_path: Path) -> list[str]:
    # The default is this account's real hb.env, which holds the Switchboard tokens on a host after the cutover.
    return ["--hb-env", str(tmp_path / "absent-hb.env")]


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


def test_shadow_by_default_takes_no_production_work(make_config: ModuleType) -> None:
    out = make_config.convert(MAC, mac_home="/Users/someone", home="/home/hibernaut", max_concurrency=2)
    data = tomllib.loads(out)
    assert data["switchboard"] == {"enabled": False, "mode": "relay"}
    assert data["gdrive"] == {"enabled": False, "proxy_url": "http://127.0.0.1:9100"}
    assert [(t["name"], t["enabled"]) for t in data["timers"]] == [("idle-work", False), ("look-around", False)]
    assert "shadow: production queues and timers off" in out.splitlines()[0]


def test_live_keeps_the_queues_and_timers_as_on_the_mac(make_config: ModuleType) -> None:
    out = make_config.convert(MAC, mac_home="/Users/someone", home="/home/hibernaut", max_concurrency=2, live=True)
    data = tomllib.loads(out)
    assert data["switchboard"]["enabled"] is True and data["gdrive"]["enabled"] is True
    assert [t.get("enabled", True) for t in data["timers"]] == [True, True]


def test_leftover_macos_path_refuses_to_write(make_config: ModuleType, tmp_path: Path) -> None:
    source, target = tmp_path / "mac.toml", tmp_path / "linux.toml"
    source.write_text(MAC + '\n[extra]\napp = "/Applications/Thing.app"  # /Library/ in a comment is fine\n')
    assert make_config.main([str(source), str(target), *no_hb_env(tmp_path)]) == 1
    assert not target.exists()


def test_main_writes_owner_only_file(make_config: ModuleType, tmp_path: Path) -> None:
    source, target = tmp_path / "mac.toml", tmp_path / "linux.toml"
    source.write_text(MAC)
    assert make_config.main([str(source), str(target), "--max-concurrency", "3", *no_hb_env(tmp_path)]) == 0
    assert stat.S_IMODE(target.stat().st_mode) == 0o600
    assert tomllib.loads(target.read_text())["runtime"]["max_concurrency"] == 3


def test_tables_are_matched_by_name_however_the_header_is_spelled(make_config: ModuleType) -> None:
    spelled = (MAC.replace("[switchboard]", '[ "switchboard" ]').replace("[gdrive]", "[ gdrive ]  # drive")
               .replace("[[timers]]", "[[ timers ]]"))
    assert spelled.count("[[ timers ]]") == 2
    data = tomllib.loads(make_config.convert(spelled, mac_home="/Users/someone", home="/home/hibernaut",
                                             max_concurrency=2))
    assert make_config.still_live(data) == []
    assert data["switchboard"]["enabled"] is False and data["gdrive"]["enabled"] is False
    assert [t["enabled"] for t in data["timers"]] == [False, False]


def test_anything_left_on_after_conversion_stops_the_run(make_config: ModuleType, tmp_path: Path) -> None:
    # Dotted keys and inline tables have no header to put the override under.
    source, target = tmp_path / "mac.toml", tmp_path / "linux.toml"
    source.write_text('gdrive.enabled = true\ntimers = [{ name = "idle-work", interval_seconds = 180 }]\n\n'
                      '[runtime]\nmax_concurrency = 5\n')
    assert make_config.main([str(source), str(target), *no_hb_env(tmp_path)]) == 1
    assert not target.exists()
    assert make_config.main([str(source), str(target), "--live", *no_hb_env(tmp_path)]) == 0
    assert make_config.still_live(tomllib.loads(target.read_text())) == ["gdrive", "timers[0] idle-work"]


def test_a_shadow_config_refuses_an_hb_env_with_switchboard_tokens(make_config: ModuleType, tmp_path: Path,
                                                                   capsys: pytest.CaptureFixture[str]) -> None:
    source, target, hb_env = tmp_path / "mac.toml", tmp_path / "linux.toml", tmp_path / "hb.env"
    source.write_text(MAC)
    args = [str(source), str(target), "--hb-env", str(hb_env)]
    # The template as installed: comments and empty assignments only.
    hb_env.write_text("# SWITCHBOARD_RELAY_TOKEN=...\nSWITCHBOARD_MCP_TOKEN=\n")
    assert make_config.main(args) == 0
    target.unlink()
    hb_env.write_text("export SWITCHBOARD_RELAY_TOKEN=prod-secret\n  SWITCHBOARD_MCP_TOKEN = other-secret\n")
    assert make_config.main(args) == 1
    err = capsys.readouterr().err
    assert "SWITCHBOARD_MCP_TOKEN, SWITCHBOARD_RELAY_TOKEN" in err and "secret" not in err
    assert not target.exists()
    assert make_config.main([*args, "--live"]) == 0


def test_ops_tools_reach_dokploy_through_the_credential_proxy(make_config: ModuleType) -> None:
    mac = MAC + '\n[ops_tools]\ndokploy_script = "~/workspace/skills/dokploy/scripts/dokploy-api.sh"\n' \
        'dokploy_proxy_url = "http://127.0.0.1:1"  # replaced\n'
    for live in (False, True):
        data = tomllib.loads(make_config.convert(mac, mac_home="/Users/someone", home="/home/hibernaut",
                                                 max_concurrency=2, live=live))
        assert data["ops_tools"] == {
            "dokploy_script": "~/workspace/skills/dokploy/scripts/dokploy-api.sh",
            "dokploy_proxy_url": "http://127.0.0.1:9200",
            "dokploy_proxy_token_file": "/home/hibernaut/.config/hibernaut/dokploy-proxy.token",
        }
    assert "ops_tools" not in tomllib.loads(make_config.convert(MAC, mac_home="/Users/someone", home="/h",
                                                                max_concurrency=2))


def test_this_hosts_slots_under_their_new_name_become_the_given_number(make_config: ModuleType) -> None:
    mac = '[runtime]\ndb_path = "./hb.db"\n[runner.local]\nmax_concurrent = 6  # this host\n'
    out = make_config.convert(mac, mac_home="/Users/someone", home="/home/hibernaut", max_concurrency=2)
    assert tomllib.loads(out)["runner"]["local"]["max_concurrent"] == 2
    assert "max_concurrent = 2  # this host" in out
