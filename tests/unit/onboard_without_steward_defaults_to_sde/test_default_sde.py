# Onboarding a project when the config has no Steward: the project still defaults to the declared sde agent.
from __future__ import annotations

import tempfile
from pathlib import Path

from agent_runtime.app.config import load_config
from scripts.onboard_project import onboard
from tests.support.onboard_project import BASE, FakeGh

WITH_SDE = BASE + '\n[executors.claude-code]\n\n[agents.sde]\nrole = "sde"\nexecutor = "claude-code"\nreview = false\n'


def test_without_a_steward_the_project_still_defaults_to_a_declared_sde() -> None:
    with tempfile.TemporaryDirectory() as tmp:
        repos = Path(tmp).resolve() / "repos"
        (repos / "hibernaut").mkdir(parents=True)
        config = repos / "hibernaut" / "hibernaut.toml"
        config.write_text(WITH_SDE, encoding="utf-8")
        onboard(["kun-g/new-tool", "--config", str(config)], run=FakeGh())
        assert load_config(config).projects["new-tool"].default_agent == "sde"
