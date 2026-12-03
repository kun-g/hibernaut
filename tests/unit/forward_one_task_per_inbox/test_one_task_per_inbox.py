# A new task goes to an inbox of its own, proj:<p>:<role>:<slug>; the code refuses it anywhere else in the project.
from agent_runtime.core.models import Event, ForwardRefused
from tests.support.inbox_forwarding import SDE
from tests.support.one_task_per_inbox import ISSUE, TASK, OneTaskCase


class OneTaskPerInboxTests(OneTaskCase):
    async def test_a_new_task_opens_an_inbox_of_its_own(self) -> None:
        forwarded = await self.steward_forwards(target_inbox=f"{SDE}:issue-7", text="build it", target_agent="sde")
        self.assertIsInstance(forwarded, Event)
        [queued] = self.queued(f"{SDE}:issue-7")
        self.assertEqual((queued.payload["text"], queued.payload["agent_id"]), ("build it", "sde"))

    async def test_a_new_task_is_refused_in_a_role_s_standing_queue(self) -> None:
        refused = await self.steward_forwards(target_inbox=SDE, text="build it", target_agent="sde")
        assert isinstance(refused, ForwardRefused)
        self.assertIn("standing queue", str(refused))
        self.assertIn(f"{SDE}:<slug>", str(refused))
        self.assertEqual(self.queued(SDE), [])

    async def test_a_new_task_is_refused_in_an_inbox_another_task_holds(self) -> None:
        self.open_task()
        refused = await self.steward_forwards(target_inbox=TASK, text="something else", target_agent="sde")
        assert isinstance(refused, ForwardRefused)
        self.assertIn(f"holds task '{ISSUE}'", str(refused))
        self.assertIn("continues", str(refused))
        self.assertEqual(self.queued(TASK), [])

    async def test_one_queued_and_not_started_holds_its_inbox_too(self) -> None:
        first = await self.steward_forwards(target_inbox=f"{SDE}:issue-7", text="build it", target_agent="sde")
        self.assertIsInstance(first, Event)
        second = await self.steward_forwards(target_inbox=f"{SDE}:issue-7", text="other work", target_agent="sde")
        self.assertIsInstance(second, ForwardRefused)

    async def test_a_task_still_open_in_a_standing_queue_finishes_there_and_takes_what_adds_to_it(self) -> None:
        old = self.open_task(SDE, "task-old")
        self.assertEqual(self.send(key="task-old", text="one more thing").inbox_id, SDE)
        added = await self.steward_forwards(target_inbox=SDE, text="and this", continues="task-old")
        assert isinstance(added, Event), added
        self.assertEqual(added.correlation_key, "task-old")
        await self.run_inbox(SDE)
        [(events, ran_in)] = self.agents["sde"].runs
        self.assertEqual([e.payload["text"] for e in events], ["one more thing", "and this"])
        assert ran_in is not None
        self.assertEqual(ran_in.session_id, old.session_id)
