from __future__ import annotations

import tempfile
import unittest
from typing import Any

from agent_runtime.app.config import parse_config
from agent_runtime.app.main import bot_executors, concurrency_limits
from agent_runtime.app.projects import build_routing_manifest
from agent_runtime.adapters.executor_cli.orca_bot import OrcaBotExecutor


def project(name: str, checkout: str, **extra: Any) -> dict[str, Any]:
    return {"repo": f"kun-g/{name}", "checkout": checkout, "inbox_id": [f"proj:{name}", f"proj:{name}:.+"],
            "inbox_bindings": [{"pattern": f"proj:{name}", "default_agent": "steward"},
                               {"pattern": f"proj:{name}:.+", "default_agent": "claude"}], **extra}


class BotConfigTests(unittest.TestCase):
    def setUp(self) -> None:
        self.checkout = self.enterContext(tempfile.TemporaryDirectory())

    def raw(self, *, bots: dict[str, Any] | None = None, **projects: dict[str, Any]) -> dict[str, Any]:
        return {
            "executors": {"claude": {"command": "claude"}, "steward": {"role": "steward"}},
            "bots": bots if bots is not None else {
                "assistant": {"bot": "AI助理", "worktree": "path:/Users/me/workspace", "environment": "mbp",
                              "timeout_minutes": 120, "description": "个人助理：整理资料、查日程"},
            },
            "projects": projects or {"hb": project("hb", self.checkout, bots=["assistant"])},
        }

    def test_a_bot_is_an_agent_of_the_projects_that_list_it_only(self) -> None:
        config = parse_config(self.raw(hb=project("hb", self.checkout, bots=["assistant"]),
                                       other=project("other", self.checkout)))
        bot = config.bots["assistant"]
        self.assertEqual((bot.bot, bot.environment, bot.worktree, bot.timeout_seconds),
                         ("AI助理", "mbp", "path:/Users/me/workspace", 7200.0))
        hb, other = config.projects["hb"], config.projects["other"]
        self.assertEqual((hb.bots, other.bots), (("assistant",), ()))
        built = bot_executors(config, hb)
        self.assertEqual(list(built), ["assistant"])
        self.assertIsInstance(built["assistant"], OrcaBotExecutor)
        self.assertEqual(bot_executors(config, other), {})
        self.assertIn("`assistant`: Orca bot `AI助理`", build_routing_manifest(hb))
        self.assertIn("个人助理：整理资料、查日程", build_routing_manifest(hb))
        self.assertNotIn("assistant", build_routing_manifest(other))
        # Its Run only waits on Orca: it takes no slot of this host.
        self.assertIn("assistant", concurrency_limits(config).remote_executors)

    def test_a_bot_must_be_declared_and_listed_by_every_project_that_routes_to_it(self) -> None:
        with self.assertRaisesRegex(ValueError, "not declared in \\[bots\\]"):
            parse_config(self.raw(hb=project("hb", self.checkout, bots=["ghost"])))
        stray = project("hb", self.checkout)
        stray["inbox_bindings"].append({"pattern": "proj:hb:bot:.+", "default_agent": "assistant"})
        stray["inbox_bindings"].reverse()
        with self.assertRaisesRegex(ValueError, "projects.hb.bots does not list"):
            parse_config(self.raw(hb=stray))
        with self.assertRaisesRegex(ValueError, "is a bot"):
            parse_config(self.raw(hb=project("hb", self.checkout, bots=["assistant"], default_agent="assistant")))

    def test_a_bot_table_is_checked(self) -> None:
        for bot, why in (
            ({"worktree": "path:/x"}, "bots.assistant.bot"),
            ({"bot": "AI助理"}, "bots.assistant.worktree"),
            ({"bot": "AI助理", "worktree": "path:/x", "timeout_minutes": 0}, "timeout_minutes"),
            ({"bot": "AI助理", "worktree": "path:/x", "chat": "new"}, "unknown keys"),
        ):
            with self.subTest(bot=bot), self.assertRaisesRegex(ValueError, why):
                parse_config(self.raw(bots={"assistant": bot}))
        with self.assertRaisesRegex(ValueError, "declared already"):
            parse_config(self.raw(bots={"claude": {"bot": "AI助理", "worktree": "path:/x"}}))
