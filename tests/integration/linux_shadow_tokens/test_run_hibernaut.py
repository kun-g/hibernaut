"""deploy/linux/bin/run-hibernaut: a shadow config ([switchboard] off) refuses to start while hb.env holds production
Switchboard tokens (the shadow tasks run as the same user and could read them); a live config requires them."""
import json
import os
import subprocess
import sys
from pathlib import Path

import pytest

SCRIPT = Path(__file__).resolve().parents[3] / "deploy" / "linux" / "bin" / "run-hibernaut"
PROD = {"SWITCHBOARD_RELAY_TOKEN": "prod-relay", "SWITCHBOARD_MCP_TOKEN": "prod-mcp", "SWITCHBOARD_EXTRA": "x"}


@pytest.fixture
def host(tmp_path: Path) -> tuple[Path, dict[str, str]]:
    conf = tmp_path / ".config" / "hibernaut"
    conf.mkdir(parents=True)
    for name in ("mcp-token", "collaboration-hub.token"):
        (conf / name).write_text("local\n")
    seen = tmp_path / "seen.json"
    # Stands in for python3.13: reading the config runs the real interpreter; starting hb records its environment.
    python = tmp_path / "python"
    python.write_text(f'#!/bin/sh\n[ "$1" = -I ] && exec {sys.executable} "$@"\n'
                      f'exec {sys.executable} -c \'import json, os; json.dump(dict(os.environ), open("{seen}", "w"))\'\n')
    python.chmod(0o755)
    env = {"PATH": os.environ["PATH"], "HOME": str(tmp_path), "HIBERNAUT_PYTHON": str(python)}
    return seen, env


def run(tmp_path: Path, env: dict[str, str], switchboard: str) -> subprocess.CompletedProcess[str]:
    config = tmp_path / "hibernaut.toml"
    config.write_text(f'[runtime]\ndb_path = "x.db"\n\n{switchboard}')
    return subprocess.run([str(SCRIPT)], env={**env, "HIBERNAUT_CONFIG": str(config)}, capture_output=True, text=True)


def test_shadow_hb_refuses_production_tokens(tmp_path, host) -> None:
    seen, env = host
    done = run(tmp_path, {**env, **PROD}, '[switchboard]\nenabled = false  # shadow\nmode = "relay"\n')
    assert done.returncode == 78
    assert "SWITCHBOARD_RELAY_TOKEN" in done.stderr and "SWITCHBOARD_MCP_TOKEN" in done.stderr
    assert "prod-" not in done.stderr
    assert not seen.exists()


def test_shadow_hb_drops_the_empty_template_lines(tmp_path, host) -> None:
    seen, env = host
    done = run(tmp_path, {**env, "SWITCHBOARD_RELAY_TOKEN": "", "SWITCHBOARD_MCP_TOKEN": ""}, "")
    assert done.returncode == 0, done.stderr
    started = json.loads(seen.read_text())
    assert not [k for k in started if k.startswith("SWITCHBOARD_")]
    assert started["HIBERNAUT_MCP_TOKEN"] == "local"


def test_shadow_hb_starts_without_any_production_token(tmp_path, host) -> None:
    seen, env = host
    done = run(tmp_path, env, "")
    assert done.returncode == 0, done.stderr
    assert seen.exists()


def test_live_hb_needs_both_tokens(tmp_path, host) -> None:
    seen, env = host
    live = '[switchboard]\nenabled = true\nmode = "relay"\n'
    done = run(tmp_path, {**env, "SWITCHBOARD_RELAY_TOKEN": "prod-relay"}, live)
    assert done.returncode != 0 and "SWITCHBOARD_MCP_TOKEN" in done.stderr
    assert not seen.exists()
    done = run(tmp_path, {**env, **PROD}, live)
    assert done.returncode == 0, done.stderr
    started = json.loads(seen.read_text())
    assert started["SWITCHBOARD_RELAY_TOKEN"] == "prod-relay" and started["SWITCHBOARD_MCP_TOKEN"] == "prod-mcp"
