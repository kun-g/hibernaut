# python -m runner.worker_service: the writable node's configuration, and the drivers it builds.
from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest

from runner.cli_drivers import TemplateCLIDriver
from runner.orca_terminal import OrcaCLIDriver
from runner.worker_service import load_worker_service_config, parse_worker_service_config, worker_driver
from runner.workspace_guard import WORKSPACE_WRITE_TOOLS, workspace_write_refusal


def _raw(tmp_path: Path, *, runner: dict[str, Any] | None = None, sde: dict[str, Any] | None = None,
         namespaces: dict[str, Any] | None = None) -> dict[str, Any]:
    (tmp_path / "node.token").write_text("a" * 40, encoding="utf-8")
    (tmp_path / "ca.pem").write_text("dummy", encoding="utf-8")
    return {
        "runner": {"runner_id": "mac-mini", "max_concurrent": 3, "readonly_only": False, "worktree_backend": "orca",
                   **(runner or {})},
        "namespaces": namespaces or {"hb": {"prefix": "hb", "allowed_callers": ["hibernaut"]}},
        "projects": {"hibernaut": {"checkout_path": str(tmp_path / "repo")}},
        "relay": {"url": "wss://hb.local:8791/ws/runner", "token_file": "node.token", "ca_file": "ca.pem"},
        "executors": {"sde": {"cli": "claude", "command": "/usr/local/bin/claude", **(sde or {})}},
    }


def test_a_multi_slot_writable_node_with_an_orca_terminal(tmp_path: Path) -> None:
    cfg = parse_worker_service_config(_raw(tmp_path), base_dir=tmp_path)

    assert (cfg.runner.max_concurrent, cfg.runner.readonly_only, cfg.runner.interactive_surface) == (3, False, "orca")
    assert cfg.tool_guard is workspace_write_refusal
    assert cfg.token_file == tmp_path / "node.token" and cfg.ca_file == tmp_path / "ca.pem"
    driver = cfg.drivers["sde"]
    assert isinstance(driver, OrcaCLIDriver)
    capability = driver.capability(interactive_surface="orca")
    # The hub sends a tool-gated run only to an executor that says it can hold each call: Orca must not drop that.
    assert capability.interactive_surface == "orca" and capability.tool_authorization
    assert ",".join(WORKSPACE_WRITE_TOOLS) in driver.base.args


def test_a_headless_node(tmp_path: Path) -> None:
    cfg = parse_worker_service_config(
        _raw(tmp_path, runner={"worktree_backend": "git", "interactive_surface": "none"}), base_dir=tmp_path)
    assert isinstance(cfg.drivers["sde"], TemplateCLIDriver)
    assert cfg.drivers["sde"].capability(interactive_surface="none").tool_authorization


@pytest.mark.parametrize(("changes", "message"), [
    ({"runner": {"readonly_only": True}}, "readonly_only = false"),
    ({"runner": {"worktree_backend": "git", "interactive_surface": "orca"}}, 'worktree_backend = "orca"'),
    ({"runner": {"worktree_backend": "git"}, "sde": {"interactive": True}}, 'interactive_surface = "orca"'),
    ({"sde": {"interactive": "false"}}, "interactive must be true or false"),
    ({"sde": {"idle_timeout_seconds": 0}}, "idle_timeout_seconds"),
    ({"sde": {"command": "claude"}}, "absolute path"),
    ({"sde": {"cli": "codex"}}, "claude, grok, or cursor-agent"),
    ({"namespaces": {"hb": {"prefix": "hb", "allowed_callers": ["someone"]}}}, "allowed_callers"),
    ({"namespaces": {"hb": {"allowed_callers": ["hibernaut"]}, "x": {"allowed_callers": ["hibernaut"]}}},
     "only hb"),
])
def test_unusable_settings_are_refused(tmp_path: Path, changes: dict[str, Any], message: str) -> None:
    with pytest.raises(ValueError, match=message):
        parse_worker_service_config(_raw(tmp_path, **changes), base_dir=tmp_path)


def test_a_plain_ws_relay_only_to_this_machine(tmp_path: Path) -> None:
    raw = _raw(tmp_path)
    raw["relay"] = {"url": "ws://hb.local:8791/ws/runner", "token_file": "node.token"}
    with pytest.raises(ValueError, match=r"relay\.url"):
        parse_worker_service_config(raw, base_dir=tmp_path)


def test_each_cli_gets_its_tool_hook() -> None:
    for cli in ("claude", "grok", "cursor-agent"):
        driver = worker_driver("sde", cli=cli, command="/bin/x")
        assert isinstance(driver, TemplateCLIDriver) and driver.tool_hook == cli and driver.calls_tools


def test_the_deploy_example_is_a_valid_interactive_node() -> None:
    example = Path(__file__).resolve().parents[3] / "deploy" / "runner" / "worker-runner.example.toml"
    cfg = load_worker_service_config(example)
    assert (cfg.runner.runner_id, cfg.runner.worktree_backend, cfg.runner.interactive_surface) == ("mac-mini", "orca", "orca")
    assert isinstance(cfg.drivers["sde"], OrcaCLIDriver)
