from __future__ import annotations

import tempfile
from pathlib import Path
from typing import Any

from agent_runtime.adapters.executor_cli import reviewer
from agent_runtime.adapters.executor_cli.reviewer import ReviewAborted, ReviewRequest
from agent_runtime.core.models import Emit, Suspend
from tests.support.review_flow_support import REPORT, ReviewFlowCase
from tests.support.sde_executor import make_base_repo


async def _collect_then_crash(request: ReviewRequest, *_: Any, **__: Any) -> dict[str, Any]:
    # What every reviewer does first, in process: compute the diff from the task's base_ref. Then the wrap a CLI
    # reviewer adds when it ran in a terminal.
    try:
        reviewer._collect_diff(request.workdir, request.base_ref)  # pyright: ignore[reportPrivateUsage]
    except ReviewAborted as exc:
        raise ReviewAborted(f"{exc} (Orca terminal: t1)") from exc
    raise ReviewAborted("reviewer crashed")


class InvalidBaseRefTests(ReviewFlowCase):
    def setUp(self) -> None:
        super().setUp()
        tmp = tempfile.TemporaryDirectory(prefix="sde_base_ref_")
        self.addCleanup(tmp.cleanup)
        repo = make_base_repo(Path(tmp.name))
        (repo / "calc.py").write_text("def divide(a, b):\n    return a / b\n")
        self.state.workdir = str(repo)

    async def review(self, base_ref: str) -> Emit | Suspend:
        self.state.base_ref = base_ref
        outcome = await self.run_flow(snapshots=["changed"], diffs={}, reviews=_collect_then_crash,
                                      reports=[REPORT])
        assert isinstance(outcome, (Emit, Suspend)), outcome
        return outcome

    async def test_a_base_ref_that_does_not_resolve_fails_the_task(self) -> None:
        cases = {
            "origin/gone": "base_ref 无效：origin/gone（在 ",
            # A checkpoint from before the inbound check: the joined line of #193.
            "origin/main created_at: 2026-12-01T15:38:00+08:00": "base_ref 无效：origin/main created_at: 2026-12-01T15:38:00+08:00（含空白",
        }
        for ref, said in cases.items():
            with self.subTest(ref):
                outcome = await self.review(ref)
                assert isinstance(outcome, Emit), outcome
                self.assertEqual(outcome.status, "failed")
                self.assertIn(f"the review could not start: {said}", outcome.messages[0])

    async def test_a_usable_base_ref_still_waits_for_a_person(self) -> None:
        outcome = await self.review("main")
        assert isinstance(outcome, Suspend), outcome
        self.assertIn("review pending: the review could not complete: reviewer crashed", outcome.prompt)
