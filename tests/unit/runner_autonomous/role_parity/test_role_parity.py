import pytest

from agent_runtime.app.autonomous_node import _build_node_executors
from agent_runtime.app.config import parse_config
from tests.unit.runner_autonomous.hub_config.test_hub_config import _base_hb_raw


def test_reviewer_rejected_by_hub_and_node(tmp_path):
    raw = _base_hb_raw()
    raw["executors"]["review"] = {"role": "code-reviewer", "interactive": False}
    cfg = parse_config(raw)
    raw["runner"]["autonomous"]["roles"] = ["review"]
    with pytest.raises(ValueError, match="SDE"):
        parse_config(raw)
    with pytest.raises(ValueError, match="SDE"):
        _build_node_executors(cfg, state_dir=tmp_path, project_filter=(), role_filter=("sde", "review"))
