# The project Steward starts in the project's main checkout, where Claude Code loads AGENTS.md by itself. Before each
# turn Hibernaut brings a clean checkout up to origin's default branch; one with local changes is left as it was and
# the Steward is told, with how to read origin's version instead.
import json
import os
import subprocess
from pathlib import Path
from typing import Any
from unittest.mock import patch

from tests.support.coder_reviewer import git
from tests.support.sde_executor import make_base_repo
from tests.support.steward import MAIN, DaemonCase
from tests.support.visible_roles import FakeOrcaTerminals

OLD = "# Rules\nTwo tracks: gemini-dev and main.\n"
NEW = "# Rules\nmain is the only development branch.\n"


def head(repo: Path, rev: str = "HEAD") -> str:
    return subprocess.run(["git", "rev-parse", rev], cwd=repo, capture_output=True, text=True, check=True).stdout.strip()


class StewardReadsOriginGuidance(DaemonCase):
    def setUp(self) -> None:
        super().setUp()
        self.origin = make_base_repo(self.root)
        self.commit(OLD)
        git(self.root, "clone", "-q", str(self.origin), str(self.repo))
        # origin moves on after the clone: the main checkout is behind.
        self.commit(NEW)
        self.log = self.root / "calls.jsonl"
        self.plan = self.root / "plan.json"
        self.enterContext(patch.dict(os.environ, {"FAKE_CLAUDE_LOG": str(self.log), "FAKE_PLAN": str(self.plan)}))
        self.orca = FakeOrcaTerminals(self.root)
        self.enterContext(patch("agent_runtime.adapters.executor_cli.orca._orca", new=self.orca))

    async def asyncTearDown(self) -> None:
        await self.orca.close_all()

    def commit(self, rules: str) -> None:
        (self.origin / "AGENTS.md").write_text(rules)
        git(self.origin, "add", "AGENTS.md")
        git(self.origin, "-c", "user.email=t@example.invalid", "-c", "user.name=t", "commit", "-qm", "rules")

    def steward(self, *, answered: bool = False) -> list[dict[str, Any]]:
        # The fake logs a Steward once as it starts and once more with what its tools answered.
        calls = [json.loads(line) for line in self.log.read_text().splitlines()]
        return [c for c in calls if c["role"] == "steward" and ("answers" in c) == answered]

    async def test_a_checkout_behind_origin_is_brought_up_before_the_turn(self) -> None:
        self.plan.write_text(json.dumps({"steward": [{"output": {"action": "reply", "message": "ok"}}]}))
        self.assertEqual((self.repo / "AGENTS.md").read_text(), OLD)
        await self.run_daemon((MAIN, "feishu:1", {"text": "what are the rules?"}))
        (launch,) = self.steward()
        self.assertEqual(launch["agents_md"], NEW)
        self.assertEqual(head(self.repo), head(self.origin))
        self.assertNotIn("## Main checkout", launch["prompt"])

    async def test_a_checkout_with_local_changes_is_left_and_the_steward_is_told(self) -> None:
        self.plan.write_text(json.dumps({"steward": [{
            "calls": [{"tool": "git", "arguments": {"args": ["show", f"{head(self.origin)}:AGENTS.md"]}}],
            "output": {"action": "reply", "message": "ok"},
        }]}))
        (self.repo / "calc.py").write_text("# a person's unfinished edit\n")
        before = head(self.repo)
        with self.assertLogs("agent_runtime.adapters.executor_cli.checkout_follow", "WARNING") as logged:
            await self.run_daemon((MAIN, "feishu:1", {"text": "what are the rules?"}))
        self.assertEqual(head(self.repo), before)
        self.assertEqual((self.repo / "calc.py").read_text(), "# a person's unfinished edit\n")
        (launch,) = self.steward()
        self.assertEqual(launch["agents_md"], OLD)
        note = launch["prompt"].split("## Main checkout\n", 1)[1]
        self.assertIn("it has local changes (1 paths)", note)
        self.assertIn("1 commits behind origin/main", note)
        self.assertIn(f"Read the project's current files from origin/main as fetched for this turn, commit "
                      f"{head(self.origin)}, with the git tool: show {head(self.origin)}:<path>, AGENTS.md first.", note)
        self.assertIn("it has local changes", logged.output[0])
        # What the note points to: origin's rules, fetched before the turn.
        (answered,) = self.steward(answered=True)
        self.assertIn("main is the only development branch.", json.dumps(answered["answers"]))
