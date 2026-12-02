from __future__ import annotations

import tomllib
from pathlib import Path


from agent_runtime.app.autonomous_node import parse_autonomous_node_config


def test_autonomous_node_example_toml_parses() -> None:
    example = Path("deploy/runner/autonomous-node.example.toml")
    raw = tomllib.loads(example.read_text(encoding="utf-8"))
    parsed = parse_autonomous_node_config(raw, base_dir=example.parent)
    assert parsed.runner_id == "mm5-auto"
    assert parsed.max_concurrent == 2
    assert parsed.interactive_surface == "orca"
    assert parsed.ca_file is not None
