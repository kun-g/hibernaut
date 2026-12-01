from __future__ import annotations

import unittest

from agent_runtime.adapters.permissions import AutoModePermissionAdapter
from agent_runtime.app.release_tools import PRODUCTION, STAGING, ReleaseConfig, parse_release


class ConfigTests(unittest.TestCase):
    def test_parse(self) -> None:
        cfg = parse_release("projects.a.release", {
            "staging_health_url": "https://pre.example/health", "production_health_url": "https://pro.example/health",
            "pretest_inbox": "sys:exploratory-testing",
        })
        self.assertEqual((cfg.staging_prefix, cfg.production_prefix, cfg.workflow), ("c", "v", "deploy.yml"))
        self.assertEqual(cfg.pretest_inbox, "sys:exploratory-testing")
        self.assertEqual(cfg.production_approvers, ())
        cfg = parse_release("projects.a.release", {
            "staging_health_url": "https://pre.example/health", "production_health_url": "https://pro.example/health",
            "production_approvers": ["ou_43456ed5ae17472375fcbb6ec0fc4661"],
        })
        self.assertEqual(cfg.production_approvers, ("ou_43456ed5ae17472375fcbb6ec0fc4661",))
        for bad in ({"staging_health_url": "ftp://x"}, {"unknown": 1}, {"staging_prefix": "v", "production_prefix": "v"},
                    {"pretest_inbox": 1}, {"pretest_inbox": "sys:a b"}, {"pretest_inbox": "../x"},
                    {"deploy_timeout_seconds": 0},
                    {"production_approvers": "ou_x"}, {"production_approvers": ["kun"]}, {"production_approvers": [""]}):
            with self.subTest(bad=bad), self.assertRaises(ValueError):
                parse_release("projects.a.release", {"staging_health_url": "https://pre.example/health",
                                                     "production_health_url": "https://pro.example/health", **bad})

    def test_pretest_bot_still_loads_with_a_warning_and_pretest_inbox_wins(self) -> None:
        urls = {"staging_health_url": "https://pre.example/health", "production_health_url": "https://pro.example/health"}
        with self.assertLogs("agent_runtime.app.release_tools", "WARNING") as logs:
            cfg = parse_release("projects.a.release", {**urls, "pretest_bot": "bot:探索式测试"})
        self.assertEqual((cfg.pretest_bot, cfg.pretest_inbox), ("bot:探索式测试", ""))
        self.assertIn("set pretest_inbox", "\n".join(logs.output))
        with self.assertLogs("agent_runtime.app.release_tools", "WARNING") as logs:
            both = parse_release("projects.a.release", {**urls, "pretest_bot": "bot:x", "pretest_inbox": "sys:t"})
        self.assertEqual((both.pretest_bot, both.pretest_inbox), ("bot:x", "sys:t"))
        self.assertIn("both set", "\n".join(logs.output))
        with self.assertRaises(ValueError):
            parse_release("projects.a.release", {**urls, "pretest_bot": "someone"})

    def test_overlapping_prefixes_are_refused_however_the_config_is_built(self) -> None:
        urls = {"staging_health_url": "https://pre.example/health", "production_health_url": "https://pro.example/health"}
        for staging, production in (("v", "v"), ("V", "v"), ("v", "V"), (" v", "v"), ("v", "vx"), ("cv", "c"),
                                    ("c", "cv"), ("v", "p"), ("vc", "p"), ("", "v"), ("c", "")):
            with self.subTest(staging=staging, production=production):
                with self.assertRaises(ValueError):
                    parse_release("projects.a.release", {**urls, "staging_prefix": staging,
                                                         "production_prefix": production})
                with self.assertRaises(ValueError):
                    ReleaseConfig(staging_prefix=staging, production_prefix=production)
        ok = ReleaseConfig(staging_prefix="c", production_prefix="p")
        self.assertEqual((ok.staging_prefix, ok.production_prefix), ("c", "p"))

    def test_staging_goes_ahead_and_production_waits(self) -> None:
        gate = AutoModePermissionAdapter()
        self.assertEqual(gate.check("release_tag", {}).action, "allow")
        self.assertEqual(gate.check(STAGING, {}).action, "allow")
        self.assertEqual(gate.check(PRODUCTION, {}).action, "defer")


if __name__ == "__main__":
    unittest.main()
