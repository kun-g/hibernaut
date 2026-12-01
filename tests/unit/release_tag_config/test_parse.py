from __future__ import annotations

import unittest

from agent_runtime.adapters.permissions import AutoModePermissionAdapter
from agent_runtime.app.release_tools import PRODUCTION, STAGING, parse_release


class ConfigTests(unittest.TestCase):
    def test_parse(self) -> None:
        cfg = parse_release("projects.a.release", {
            "staging_health_url": "https://pre.example/health", "production_health_url": "https://pro.example/health",
            "pretest_bot": "bot:探索式测试",
        })
        self.assertEqual((cfg.staging_prefix, cfg.production_prefix, cfg.workflow), ("c", "v", "deploy.yml"))
        self.assertEqual(cfg.pretest_bot, "bot:探索式测试")
        self.assertEqual(cfg.production_approvers, ())
        cfg = parse_release("projects.a.release", {
            "staging_health_url": "https://pre.example/health", "production_health_url": "https://pro.example/health",
            "production_approvers": ["ou_43456ed5ae17472375fcbb6ec0fc4661"],
        })
        self.assertEqual(cfg.production_approvers, ("ou_43456ed5ae17472375fcbb6ec0fc4661",))
        for bad in ({"staging_health_url": "ftp://x"}, {"unknown": 1}, {"staging_prefix": "v", "production_prefix": "v"},
                    {"pretest_bot": "someone"}, {"deploy_timeout_seconds": 0},
                    {"production_approvers": "ou_x"}, {"production_approvers": ["kun"]}, {"production_approvers": [""]}):
            with self.subTest(bad=bad), self.assertRaises(ValueError):
                parse_release("projects.a.release", {"staging_health_url": "https://pre.example/health",
                                                     "production_health_url": "https://pro.example/health", **bad})


    def test_staging_goes_ahead_and_production_waits(self) -> None:
        gate = AutoModePermissionAdapter()
        self.assertEqual(gate.check("release_tag", {}).action, "allow")
        self.assertEqual(gate.check(STAGING, {}).action, "allow")
        self.assertEqual(gate.check(PRODUCTION, {}).action, "defer")


if __name__ == "__main__":
    unittest.main()
