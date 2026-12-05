import asyncio

from agent_runtime.core.models import Emit, SessionRef
from tests.support.pr_delivery import git
from tests.support.sde_delivery import SDEDeliveryCase, dev, event


class TestCancelledAfterThePRRunsAgainIntoIt(SDEDeliveryCase):
    # An update that runs out of --drain-timeout cancels a Run in progress, and the next process runs its events again
    # in the same session and worktree. Here the task had already pushed its commits and opened its PR.
    async def test_the_rerun_keeps_the_pushed_commits_and_updates_the_same_pr(self):
        started, gate = self.root / "started", self.root / "gate"
        hold = ["sh", "-c", f'touch "{started}"; while [ ! -f "{gate}" ]; do sleep 0.02; done']
        self.set_plan(sde=[dev({"calc.py": "x = 1\n"}),
                           {**dev({"calc.py": "x = 2\n"}, commit="follow-up"), "run": [hold]},
                           dev({"calc.py": "x = 3\n"}, commit="rerun")])
        executor = self.executor(review=False, delivery=self.delivery())
        first = await executor.execute([event(self.payload())], None, self.caps)
        assert isinstance(first, Emit), first
        self.assertIn("Delivery: pr_open", first.messages[0])
        pushed = self.remote_head("hb/task-1")
        session = SessionRef(session_id=first.session_id or "s", inbox_id="proj:x", correlation_key="task:1",
                             executor_id="sde", executor_session_id=first.executor_session_id)

        # A follow-up Run is cancelled while its developer works, as the daemon cancels it after --drain-timeout.
        follow_up = event(self.payload(text="also handle negative zero"))
        running = asyncio.create_task(executor.execute([follow_up], session, self.caps))
        while not started.exists():
            self.assertFalse(running.done(), running)
            await asyncio.sleep(0.02)
        running.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await running
        gate.touch()
        self.assertEqual(self.remote_head("hb/task-1"), pushed)

        # The next process runs the same events again, in the same session and worktree.
        again = await self.executor(review=False, delivery=self.delivery()).execute([follow_up], session, self.caps)
        assert isinstance(again, Emit), again
        # The developer goes on in the task's CLI session, as before the cancelled Run.
        rerun_call = self.calls("sde")[-1]
        self.assertEqual(rerun_call["argv"][rerun_call["argv"].index("--resume") + 1], first.executor_session_id)
        self.assertIn("Delivery: pr_open", again.messages[0])
        self.assertIn("PR: https://github.example/o/r/pull/1", again.messages[0])
        self.assertEqual(len(self.gh_calls("create")), 1)
        self.assertEqual(len(self.gh_state()["prs"]), 1)
        head = self.remote_head("hb/task-1")
        self.assertEqual(git(self.bare, "show", f"{head}:calc.py"), "x = 3")
        # What the first Run pushed stays on the branch the PR shows: nothing was force-pushed away.
        git(self.bare, "merge-base", "--is-ancestor", pushed, head)
