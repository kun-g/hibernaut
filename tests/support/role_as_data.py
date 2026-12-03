# A deployment with one role written as data ([roles.tester]) beside the built-in ones, for the role-as-data tests.
from __future__ import annotations

import json
import sys
from pathlib import Path
from typing import Any

from agent_runtime.app.config import HibernautConfig
from agent_runtime.app.main import build_daemon_from_config

FAKE = Path(__file__).resolve().with_name("fake_role_claude.py")
REPORT = {"type": "object", "properties": {"verdict": {"type": "string", "enum": ["ok", "broken"]},
                                           "findings": {"type": "array", "items": {"type": "string"}}},
          "required": ["verdict", "findings"]}
GOOD = {"verdict": "broken", "findings": ["README.md:1 says nothing"]}
# Read, Grep and Glob are tools the gate does not know: until a table allows them, every launch waits for a person.
ALLOW = {"roles": {"tester": {"allow": ["tester.launch", "Read", "Grep", "Glob"]}}}


def raw(root: Path, checkout: Path, *, role: dict[str, Any] | None = None,
        permissions: dict[str, Any] | None = None) -> dict[str, Any]:
    launcher = root / "claude"
    launcher.write_text(f'#!/bin/sh\nexec "{sys.executable}" -S "{FAKE}" "$@"\n')
    launcher.chmod(0o700)
    (root / "roles").mkdir(exist_ok=True)
    (root / "roles" / "SKILL.md").write_text("# Tester\nRead the README and judge it.\n")
    (root / "roles" / "report.json").write_text(json.dumps(REPORT))
    project: dict[str, Any] = {"repo": "o/demo", "checkout": str(checkout), "inbox_id": "proj:demo",
                               "default_agent": "tester-1", "terminal_backend": "none"}
    if permissions is not None:
        project["permissions"] = permissions
    return {
        "runtime": {"db_path": ":memory:", "default_agent": "tester-1"},
        "launchers": {"fake": {"command": str(launcher)}},
        "roles": {"tester": role if role is not None else {
            "description": "Reads the project and reports what is broken.",
            "instructions": ["roles/SKILL.md"],
            "tools": ["Read", "Grep", "Glob"],
            "report": "roles/report.json",
        }},
        "executors": {"claude": {"launcher": "fake"}, "sde": {"role": "sde"}, "code-reviewer": {"role": "code-reviewer"}},
        "agents": {"tester-1": {"role": "tester", "executor": "claude"},
                   "steward": {"role": "steward", "executor": "claude"}},
        "projects": {"demo": project},
    }


def executor(cfg: HibernautConfig, agent: str) -> Any:
    daemon = build_daemon_from_config(cfg)
    try:
        worker = daemon.pool._worker_factory("proj:demo", "w")  # type: ignore[attr-defined]  # pyright: ignore[reportPrivateUsage, reportAttributeAccessIssue, reportUnknownMemberType, reportUnknownVariableType]
        return worker._executors[agent]  # pyright: ignore[reportPrivateUsage, reportUnknownMemberType, reportUnknownVariableType]
    finally:
        daemon.close()
