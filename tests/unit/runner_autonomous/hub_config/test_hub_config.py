from __future__ import annotations

from typing import Any

import pytest

from agent_runtime.app.config import parse_config


def _base_hb_raw() -> dict[str, Any]:
    return {
        "runtime": {"default_executor": "sde", "db_path": "/tmp/hb-test.db"},
        "projects": {
            "demo": {
                "inbox_id": "demo:main",
                "repo": "kun-g/demo",
                "checkout": "/tmp/demo-repo",
            }
        },
        "executors": {
            "sde": {
                "role": "sde",
                "interactive": True,
                "review": False,
            }
        },
        "runner": {
            "enabled": True,
            "mode": "relay",
            "listen_host": "127.0.0.1",
            "listen_port": 8780,
            "runner_id": "host",
            "autonomous": {
                "roles": ["sde"],
                "timeout_seconds": 1800,
                "node_wait_retry_seconds": 120,
                "include_host_node": True,
            },
        },
    }


def test_runner_autonomous_config_validation() -> None:
    cfg = parse_config(_base_hb_raw())
    assert cfg.runner.autonomous.roles == ("sde",)
    assert cfg.runner.autonomous.timeout_seconds == 1800.0
    assert cfg.runner.autonomous.node_wait_retry_seconds == 120
    assert cfg.runner.autonomous.include_host_node is True

    # Overlap with runner.sde.roles is rejected.
    bad_overlap = _base_hb_raw()
    bad_overlap["executors"]["sde"]["interactive"] = False
    bad_overlap["runner"]["sde"] = {"roles": ["sde"]}
    with pytest.raises(ValueError, match=r"both runner\.sde\.roles and runner\.autonomous\.roles"):
        parse_config(bad_overlap)

    # Requires relay mode.
    bad_mode = _base_hb_raw()
    bad_mode["runner"]["mode"] = "in_process"
    with pytest.raises(ValueError, match=r'runner\.autonomous\.roles needs runner\.enabled = true and mode = "relay"'):
        parse_config(bad_mode)

    # Unknown role rejected.
    bad_role = _base_hb_raw()
    bad_role["runner"]["autonomous"]["roles"] = ["ghost"]
    with pytest.raises(ValueError, match="not a declared role executor"):
        parse_config(bad_role)
