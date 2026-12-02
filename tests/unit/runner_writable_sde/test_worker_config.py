from __future__ import annotations

from pathlib import Path

import pytest

from runner.orca_terminal import OrcaCLIDriver
from runner.worker_service import parse_worker_service_config
from runner.workspace_guard import workspace_write_refusal


def test_parse_worker_service_config_multislot_and_validation(tmp_path: Path) -> None:
    repo = tmp_path / "repo"
    repo.mkdir()
    tok = tmp_path / "node.token"
    tok.write_text("a" * 40, encoding="utf-8")
    ca = tmp_path / "ca.pem"
    ca.write_text("dummy", encoding="utf-8")

    cfg = parse_worker_service_config(
        {
            "runner": {
                "runner_id": "mac-mini",
                "max_concurrent": 3,
                "readonly_only": False,
                "worktree_backend": "git",
                "interactive_surface": "orca",
            },
            "namespaces": {"hb": {"prefix": "hb", "allowed_caller": "hibernaut"}},
            "projects": {"hibernaut": {"checkout_path": str(repo)}},
            "relay": {"url": "wss://hb.local:8791/ws/runner", "token_file": str(tok), "ca_file": str(ca)},
            "executors": {"sde": {"cli": "claude", "command": "/usr/bin/true", "interactive": True}},
        },
        base_dir=tmp_path,
    )
    assert cfg.runner.max_concurrent == 3
    assert cfg.runner.readonly_only is False
    assert cfg.runner.interactive_surface == "orca"
    assert cfg.tool_guard is workspace_write_refusal
    assert isinstance(cfg.drivers["sde"], OrcaCLIDriver)

    # Hibernaut sends headless Runs only: an executor is headless unless it says otherwise, even on an Orca node.
    headless = parse_worker_service_config(
        {
            "runner": {"runner_id": "mac-mini", "max_concurrent": 2, "readonly_only": False,
                       "interactive_surface": "orca"},
            "namespaces": {"hb": {"prefix": "hb", "allowed_caller": "hibernaut"}},
            "projects": {"hibernaut": {"checkout_path": str(repo)}},
            "relay": {"url": "ws://127.0.0.1:8791/ws/runner", "token_file": str(tok)},
            "executors": {"sde": {"cli": "claude", "command": "/usr/bin/true"}},
        },
        base_dir=tmp_path,
    )
    assert not isinstance(headless.drivers["sde"], OrcaCLIDriver)

    with pytest.raises(ValueError, match="readonly_only = false"):
        parse_worker_service_config(
            {
                "runner": {"runner_id": "mac-mini", "max_concurrent": 2, "readonly_only": True},
                "namespaces": {"hb": {"prefix": "hb", "allowed_caller": "hibernaut"}},
                "projects": {"hibernaut": {"checkout_path": str(repo)}},
                "relay": {"url": "ws://127.0.0.1:8791/ws/runner", "token_file": str(tok)},
                "executors": {"sde": {"cli": "claude", "command": "/usr/bin/true", "interactive": False}},
            },
            base_dir=tmp_path,
        )
