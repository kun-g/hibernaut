import subprocess

import pytest

from dashboard import fleet_probe


@pytest.mark.parametrize(("config_arg", "owner"), [
    ("--config node.toml", 17),
    ("--config=node.toml", 17),
    ("--config other.toml", None),
])
def test_node_lock_owner_must_use_observed_configuration(tmp_path, monkeypatch, config_arg, owner):
    (tmp_path / "runner.lock").touch()
    monkeypatch.setattr(subprocess, "run", lambda *a, **kw: subprocess.CompletedProcess(a, 0, "17\n", ""))
    monkeypatch.setattr(subprocess, "check_output", lambda *a, **kw:
                        f"python3 -m agent_runtime.app.autonomous_node {config_arg}")
    monkeypatch.setattr(fleet_probe, "_names", lambda *a: [str(tmp_path)])
    assert fleet_probe._node_pid(tmp_path / "node.toml", tmp_path) == owner
