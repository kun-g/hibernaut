from __future__ import annotations

import resource
import unittest
from unittest.mock import patch

from agent_runtime.app.autonomous_node import raise_open_file_limit


class _Limits:
    def __init__(self, soft: int, hard: int, ceiling: int | None = None) -> None:
        self.soft, self.hard, self.ceiling = soft, hard, ceiling

    def get(self, which: int) -> tuple[int, int]:
        return self.soft, self.hard

    def set(self, which: int, limits: tuple[int, int]) -> None:
        if self.ceiling is not None and limits[0] > self.ceiling:
            raise ValueError("not allowed")
        self.soft = limits[0]


class OpenFileLimitTests(unittest.TestCase):
    # 12-05: launchd gave the MBP node 256 open files and every delivery's pytest -n auto failed with EMFILE.
    def run_with(self, limits: _Limits) -> tuple[int, int] | None:
        with patch.object(resource, "getrlimit", limits.get), patch.object(resource, "setrlimit", limits.set):
            return raise_open_file_limit()

    def test_a_launchd_limit_is_raised(self) -> None:
        limits = _Limits(256, resource.RLIM_INFINITY)

        self.assertEqual(self.run_with(limits), (256, 65536))
        self.assertEqual(limits.soft, 65536)

    def test_it_stays_under_the_hard_limit(self) -> None:
        limits = _Limits(256, 4096)

        self.assertEqual(self.run_with(limits), (256, 4096))

    def test_it_falls_back_when_the_system_refuses_the_first_value(self) -> None:
        limits = _Limits(256, resource.RLIM_INFINITY, ceiling=10240)

        self.assertEqual(self.run_with(limits), (256, 10240))

    def test_a_high_enough_limit_is_left_alone(self) -> None:
        limits = _Limits(1048576, resource.RLIM_INFINITY)

        self.assertIsNone(self.run_with(limits))
        self.assertEqual(limits.soft, 1048576)
