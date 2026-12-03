# An event from outside whose key names an open task goes straight to that task's inbox, with no Steward in between.
from agent_runtime.core.models import Emit
from tests.support.inbox_forwarding import MAIN, SDE
from tests.support.one_task_per_inbox import ISSUE, TASK, OneTaskCase


class KnownKeyTests(OneTaskCase):
    async def test_an_event_of_a_running_task_joins_its_session_and_the_steward_never_sees_it(self) -> None:
        session = self.open_task()
        result = self.send(key=ISSUE, text="CI failed on the PR")
        self.assertEqual(result.inbox_id, TASK)
        [event] = self.queued(TASK)
        self.assertEqual(event.payload["text"], "CI failed on the PR")
        self.assertNotIn("requested_inbox", event.payload)
        self.assertEqual(self.queued(MAIN), [])
        self.agents["sde"].script = lambda _e, _s, _c: Emit(messages=("fixed",))
        await self.run_inbox(TASK)
        await self.run_inbox(MAIN)
        self.assertEqual(self.agents["steward"].runs, [])
        [(events, ran_in)] = self.agents["sde"].runs
        self.assertEqual([e.payload["text"] for e in events], ["CI failed on the PR"])
        assert ran_in is not None
        self.assertEqual(ran_in.session_id, session.session_id)

    async def test_a_suspended_task_takes_it_too(self) -> None:
        self.open_task(status="suspended")
        self.assertEqual(self.send(key=ISSUE).inbox_id, TASK)

    async def test_it_goes_there_whichever_inbox_the_sender_named(self) -> None:
        self.open_task()
        for named in (MAIN, SDE, f"{SDE}:somewhere-else"):
            with self.subTest(named=named):
                self.assertEqual(self.send(named, key=ISSUE, executor_id="sde").inbox_id, TASK)

    async def test_a_review_of_a_task_goes_to_the_task_with_the_reviewer_it_names(self) -> None:
        self.open_task(key="task-7")
        result = self.send(key="review:task-7", review_of="task-7", executor_id="code-reviewer")
        self.assertEqual(result.inbox_id, TASK)
        [event] = self.queued(TASK)
        self.assertEqual(event.payload["executor_id"], "code-reviewer")

    async def test_a_task_sent_but_not_started_takes_what_follows_it(self) -> None:
        forwarded = await self.steward_forwards(target_inbox=f"{SDE}:issue-9", text="build it", target_agent="sde")
        assert not isinstance(forwarded, Exception), forwarded
        key = forwarded.correlation_key
        assert key is not None
        self.assertEqual(self.send(key=key, text="and this").inbox_id, f"{SDE}:issue-9")
        self.assertEqual([e.payload["text"] for e in self.queued(f"{SDE}:issue-9")], ["build it", "and this"])

    async def test_two_open_tasks_with_one_key_leave_the_choice_to_the_steward(self) -> None:
        self.open_task()
        self.open_task(f"{SDE}:issue-42-again")
        self.assertEqual(self.send(key=ISSUE).inbox_id, MAIN)
