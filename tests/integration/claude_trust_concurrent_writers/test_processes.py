"""Separate processes write ~/.claude.json at once, as hb's gates and running Claude Code sessions do: with
<config>.lock taken and the file read again inside it, every process's key survives."""
import json
import os
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]

WRITER = """
import json, os, sys, time
sys.path.insert(0, sys.argv[1])
from pathlib import Path
from agent_runtime.adapters.executor_cli.claude_gate import config_lock, trust_folder
config, kind, name = Path(sys.argv[2]), sys.argv[3], sys.argv[4]
for n in range(10):
    if kind == "trust":
        folder = config.parent / f"{name}-{n}"
        folder.mkdir(exist_ok=True)
        assert trust_folder(config, folder) == "granted"
    else:
        with config_lock(config):
            data = json.loads(config.read_text())
            data[f"{name}-{n}"] = True
            tmp = config.with_name(f"{config.name}.{os.getpid()}")
            tmp.write_text(json.dumps(data))
            os.replace(tmp, config)
"""


def test_processes_writing_at_once_lose_no_key(tmp_path: Path) -> None:
    config = tmp_path / ".claude.json"
    config.write_text(json.dumps({"projects": {}}))
    procs = [subprocess.Popen([sys.executable, "-I", "-c", WRITER, str(ROOT / "src"), str(config), kind, f"{kind}{i}"])
             for i in range(4) for kind in ("trust", "save")]
    assert [p.wait(timeout=120) for p in procs] == [0] * len(procs)
    data = json.loads(config.read_text())
    trusted = {Path(k).name for k, v in data["projects"].items() if v.get("hasTrustDialogAccepted") is True}
    assert trusted == {f"trust{i}-{n}" for i in range(4) for n in range(10)}
    assert {k for k in data if k.startswith("save")} == {f"save{i}-{n}" for i in range(4) for n in range(10)}
    assert not (tmp_path / ".claude.json.lock").exists()
    assert [p.name for p in tmp_path.iterdir() if p.name.endswith(".tmp")] == []
    assert os.stat(config).st_size > 0
