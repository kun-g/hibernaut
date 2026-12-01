from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest

from agent_runtime.app.config import parse_config

URLS = {"staging_health_url": "https://pre.example/health", "production_health_url": "https://pro.example/health"}


def config(tmp_path: Path, *, release: dict[str, Any], bindings: list[dict[str, Any]]) -> dict[str, Any]:
    return {
        "executors": {"tester": {"command": "/bin/true"}, "ops": {"role": "steward"}},
        "runtime": {"inbox_bindings": bindings},
        "projects": {"p": {"repo": "fixture/p", "checkout": str(tmp_path / "p"), "inbox_id": ["proj:p", "proj:p:.+"],
                           "delivery": {"open_pr": True}, "release": {**URLS, **release}}},
    }


def bound_tester(tmp_path: Path) -> dict[str, Any]:
    home = tmp_path / "tester"
    home.mkdir(exist_ok=True)
    return {"pattern": "sys:exploratory-testing", "default_agent": "tester", "agents": ["tester"],
            "workdir": str(home)}


def test_the_tester_inbox_loads_when_something_is_bound_to_it(tmp_path: Path) -> None:
    loaded = parse_config(config(tmp_path, release={"pretest_inbox": "sys:exploratory-testing"},
                                 bindings=[bound_tester(tmp_path)]))
    release = loaded.projects["p"].release
    assert release is not None and release.pretest_inbox == "sys:exploratory-testing"


def test_off_by_default(tmp_path: Path) -> None:
    release = parse_config(config(tmp_path, release={}, bindings=[])).projects["p"].release
    assert release is not None and release.pretest_inbox == ""


def test_a_tester_inbox_nobody_is_bound_to_is_refused(tmp_path: Path) -> None:
    # Otherwise every healthy pre-release would queue a request that stays pending forever.
    with pytest.raises(ValueError, match=r"projects\.p\.release\.pretest_inbox 'sys:nobody' has no binding"):
        parse_config(config(tmp_path, release={"pretest_inbox": "sys:nobody"}, bindings=[bound_tester(tmp_path)]))


def test_an_inbox_that_takes_only_peoples_requests_is_refused(tmp_path: Path) -> None:
    ops = {"pattern": "sys:ops", "default_agent": "ops", "agents": ["ops"], "workdir": str(tmp_path),
           "checkout_access": "readonly", "system_tools": True}
    with pytest.raises(ValueError, match=r"pretest_inbox.*system_tools"):
        parse_config(config(tmp_path, release={"pretest_inbox": "sys:ops"}, bindings=[ops]))
