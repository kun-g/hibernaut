from __future__ import annotations

import tempfile
import unittest
from pathlib import Path
from typing import Any

from agent_runtime.adapters.executor_cli import steward
from agent_runtime.adapters.executor_cli.steward_tools import StewardTools
from agent_runtime.app.config import HibernautConfig, parse_config
from agent_runtime.app.projects import build_global_manifest, build_system_manifest

ASH, OPS = "user:main", "sys:ops"
# What could run a command or change a file: none of it is offered to the chat's Steward.
COMMAND_LINE = ("Bash", "Edit", "Write", "MultiEdit", "NotebookEdit", "Task", "Agent", "run_command",
                "onboard_project", "complete_project")


class ConfigTests(unittest.TestCase):
    def setUp(self) -> None:
        self.root = Path(self.enterContext(tempfile.TemporaryDirectory())).resolve()
        for name in ("work", "ops", "a"):
            (self.root / name).mkdir()
        self.token = self.root / "proxy-token"
        self.token.write_text("x" * 20)
        self.token.chmod(0o600)

    def raw(self, *, ash: dict[str, Any] | None = None, ops: dict[str, Any] | None = None,
            sections: dict[str, Any] | None = None) -> dict[str, Any]:
        def clean(binding: dict[str, Any]) -> dict[str, Any]:
            return {k: v for k, v in binding.items() if v is not None}

        return {
            "runtime": {"inbox_bindings": [
                clean({"pattern": ASH, "default_agent": "ash", "agents": ["ash"], "workdir": str(self.root / "work"),
                       "checkout_access": "readonly", "forward_to": ["proj:a", OPS], "repo_tools": True,
                       **(ash or {})}),
                clean({"pattern": OPS, "default_agent": "hibernaut-ops", "agents": ["hibernaut-ops"],
                       "workdir": str(self.root / "ops"), "checkout_access": "readonly", "system_tools": True,
                       **(ops or {})}),
            ]},
            "executors": {"cli": {"command": "x"}, "claude-code": {"harness": "claude-code"}},
            "agents": {
                "ash": {"role": "steward", "executor": "claude-code"},
                "hibernaut-ops": {"role": "steward", "executor": "claude-code"},
                "front": {"role": "steward", "executor": "claude-code"},
                "plain": {"executor": "cli"},
            },
            "projects": {"a": {"repo": "o/a", "checkout": str(self.root / "a"), "worktree_backend": "git",
                               "inbox_id": ["proj:a", "proj:a:.+"], "default_agent": "front"}},
            "gdrive": {"proxy_url": "http://127.0.0.1:9100", "proxy_token_file": str(self.token)},
            "repo_tools": {"owner": "kun-g"},
            **(sections or {}),
        }

    def parse(self, **kwargs: Any) -> HibernautConfig:
        return parse_config(self.raw(**kwargs))

    def refused(self, message: str, **kwargs: Any) -> None:
        with self.assertRaisesRegex(ValueError, message):
            self.parse(**kwargs)

    def test_the_two_inboxes_and_their_tools(self) -> None:
        config = self.parse()
        ash, ops = config.runtime.inbox_bindings
        self.assertEqual((ash.repo_tools, ash.person_only, ash.forward_to), (True, False, ("proj:a", OPS)))
        self.assertTrue(ops.person_only and ops.system_tools)
        # A system inbox takes a person's work only and passes none on.
        self.assertTrue(ops.route().system)
        self.assertEqual(config.repo_tools.owner, "kun-g")
        self.assertEqual(config.repo_tools.allowed_owners, ("kun-g",))

    def test_a_system_inbox_is_kept_narrow(self) -> None:
        self.refused("system_tools needs a pattern that is one exact inbox id", ops={"pattern": "sys:ops.*"})
        self.refused("system_tools needs an inbox id that starts with sys:", ops={"pattern": "user:ops"},
                     ash={"forward_to": ["proj:a"]})
        self.refused("needs checkout_access = \"readonly\"", ops={"checkout_access": "readwrite"})
        self.refused("system_tools needs agents with role steward only", ops={"agents": ["hibernaut-ops", "plain"]})
        self.refused("passes no work on", ops={"forward_to": ["proj:a"]})
        self.refused("repo_tools belongs to the general Steward", ops={"repo_tools": True})
        self.refused("ops_tools not supported", ops={"ops_tools": True})

    def test_create_repo_belongs_to_the_chat_s_inbox_and_needs_its_settings(self) -> None:
        self.refused("repo_tools needs one exact inbox id", ash={"pattern": "user:.*", "forward_to": None})
        self.refused("needs \\[repo_tools\\] owner", sections={"repo_tools": {}})
        self.refused("needs \\[gdrive\\] proxy_url and proxy_token_file", sections={"gdrive": {}})
        self.refused("is not a GitHub owner", sections={"repo_tools": {"owner": "Kun G"}})
        self.refused("must include", sections={"repo_tools": {"owner": "kun-g", "allowed_owners": ["other"]}})
        self.refused("is not a GitHub owner", sections={"repo_tools": {"owner": "kun-g",
                                                                      "allowed_owners": ["kun-g", "bad/org"]}})
        self.refused("repo_tools must be true or false", ash={"repo_tools": "yes"})

    def test_a_timer_cannot_reach_a_system_inbox(self) -> None:
        with self.assertRaisesRegex(ValueError, "has system_tools"):
            parse_config({**self.raw(), "timers": [{"name": "t", "inbox_id": OPS, "interval_seconds": 60}]})

    def test_the_chat_s_steward_is_told_of_the_system_inbox_and_of_create_repo(self) -> None:
        config = self.parse()
        ash, ops = config.runtime.inbox_bindings
        manifest = build_global_manifest(ASH, ash.binding, tuple(config.agents.values()), (), "ash", (ops,),
                                         repo_owner="kun-g", repo_owners=("kun-g", "LambdaTheory"))
        self.assertIn("`sys:ops`: agent `hibernaut-ops`. Onboards projects", manifest)
        self.assertIn("private repository under `kun-g` by default", manifest)
        self.assertIn("Allowed GitHub owners: kun-g, LambdaTheory", manifest)
        self.assertIn("a system inbox", build_system_manifest(OPS, ops.binding, ()))


class ToolListTests(unittest.TestCase):
    # What each Steward is offered, as the launcher's --allowedTools lists it.
    def tools(self, **kwargs: Any) -> list[str]:
        return [t["name"] for t in StewardTools.definitions(projectless=True, **kwargs)]

    def test_the_chat_s_steward_has_create_repo_and_no_command_line(self) -> None:
        offered = self.tools(status=True, repo=True)
        create = next(t for t in StewardTools.definitions(projectless=True, repo=True) if t["name"] == "create_repo")
        self.assertIn("owner", create["inputSchema"]["properties"])
        self.assertNotIn("owner", create["inputSchema"]["required"])
        self.assertIn("create_repo", offered)
        self.assertIn("forward_to_inbox", offered)
        for name in COMMAND_LINE:
            self.assertNotIn(name, offered)
        # Claude Code's own tools are switched off and refused for every Steward run.
        self.assertIn("Bash", steward._REFUSED_TOOLS)  # pyright: ignore[reportPrivateUsage]
        self.assertNotIn("create_repo", self.tools(status=True))


if __name__ == "__main__":
    unittest.main()
