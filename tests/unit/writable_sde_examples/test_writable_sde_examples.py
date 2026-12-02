# The writable SDE node's shipped examples (deploy/runner/WRITABLE.md) fit the services and each other.
from __future__ import annotations

import plistlib
import textwrap
import tomllib
from pathlib import Path
from typing import Any

from agent_runtime.app.config import parse_config
from runner.orca_terminal import OrcaCLIDriver
from runner.worker_service import load_worker_service_config
from tests.support.runner_composition import raw_config, relay
from tests.support.runner_pilot_support import ROOT


def _host_example() -> dict[str, Any]:
    text = (ROOT / "deploy/runner/WRITABLE.md").read_text(encoding="utf-8")
    block = text.split("<!-- hibernaut.toml -->", 1)[1].split("```toml", 1)[1].split("```", 1)[0]
    return tomllib.loads(textwrap.dedent(block))


def test_node_and_host_examples_agree(tmp_path: Path) -> None:
    node = load_worker_service_config(ROOT / "deploy/runner/worker-runner.example.toml")
    assert node.runner.readonly_only is False and node.runner.interactive_surface == "none"
    assert not any(isinstance(d, OrcaCLIDriver) for d in node.drivers.values())

    host = _host_example()["runner"]
    token = tmp_path / "mm5.token"
    token.write_text("t" * 40, encoding="utf-8")
    token.chmod(0o600)
    nodes = {name: {**entry, "token_file": str(token)} for name, entry in host["nodes"].items()}
    raw = raw_config(tmp_path, relay(executors=[], nodes=nodes, sde=host["sde"]))
    raw["executors"]["sde"] = {"role": "sde", "review": False, "interactive": False}
    config = parse_config(raw)
    assert config.runner.sde.bash == "policy"
    assert [n.runner_id for n in config.runner.nodes] == [node.runner.runner_id]
    assert config.runner.sde.executor in node.drivers

    plist = plistlib.loads((ROOT / "deploy/runner/com.hibernaut.runner-worker.plist.example").read_bytes())
    assert plist["ProgramArguments"][1:4] == ["-m", "runner.worker_service", "--config"]
    assert plist["ProgramArguments"][4].endswith("/worker-runner.toml")
    assert set(plist["EnvironmentVariables"]) == {"PYTHONPATH", "PATH"}
