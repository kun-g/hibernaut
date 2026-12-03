# The base moved after the PR was prepared, and the developer merged it keeping only the task's side: the tree is the
# reviewed one, but the merge dropped the newer base's changes, so the tools refuse to publish it until the review
# has seen it.
from agent_runtime.core.models import Emit
from tests.support.sde_agent_delivery import MERGE, OPEN, WAIT, AgentDeliveryCase, deliver
from tests.support.sde_delivery import PASS, dev


class TestNewerBaseKeptSide(AgentDeliveryCase):
    async def test_a_newer_base_merged_to_the_reviewed_tree_is_reviewed(self):
        upstream = self.root / "upstream"
        ident = ["-c", "user.name=u", "-c", "user.email=u@example.com"]
        turn = deliver(OPEN, after=(OPEN,), commit=None)
        turn["run"] = [
            ["git", "clone", "-q", str(self.bare), str(upstream)],
            ["sh", "-c", f'printf "y = 1\\n" > "{upstream}/upstream.py"'],
            ["git", "-C", str(upstream), "add", "-A"],
            ["git", "-C", str(upstream), *ident, "commit", "-qm", "base moves"],
            ["git", "-C", str(upstream), "push", "-q", "origin", "HEAD:main"],
            ["git", "fetch", "-q", "origin"],
            ["git", *ident, "merge", "-q", "-s", "ours", "-m", "keep the task side", "origin/main"],
        ]
        self.set_plan(sde=[dev({"calc.py": "x = 1\n"}), turn, deliver(OPEN, WAIT, MERGE)], reviewer=[PASS, PASS])
        outcome = await self.start(self.executor(delivery=self.agent_delivery()))
        assert isinstance(outcome, Emit), outcome
        self.assertEqual(self.results()[:2], ["done", "refused"])
        self.assertIn("refused: the branch has changes since the passed review", self.answers()[1][1])
        reviews = self.calls("reviewer")
        self.assertEqual(len(reviews), 2)
        # Measured from the newer base, the re-review sees the base's file the merge dropped.
        self.assertIn("upstream.py", reviews[1]["prompt"].split("## Changes since the passed review")[1])
        self.assertIn("Delivery: merged", outcome.messages[0])
