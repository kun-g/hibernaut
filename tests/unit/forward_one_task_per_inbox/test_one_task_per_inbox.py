# A new task goes to an inbox of its own, proj:<p>:<role>:<slug>; the code refuses it anywhere else in the project.
from collections.abc import Sequence

from agent_runtime.core.models import Event, ForwardRefused, RunOutcome, SessionRef, Silent
from agent_runtime.core.ports import RunCapabilities
from tests.support.direct_queue import queue_into
from tests.support.inbox_forwarding import MAIN, SDE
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

    async def test_one_run_cannot_put_two_tasks_in_one_inbox(self) -> None:
        found: list[Event | ForwardRefused] = []

        def script(_e: Sequence[Event], _s: SessionRef | None, caps: RunCapabilities) -> RunOutcome:
            for text in ("first", "second"):
                try:
                    found.append(caps.forward_to_inbox(f"{SDE}:issue-7", text, target_agent="sde"))
                except ForwardRefused as exc:
                    found.append(exc)
            return Silent()

        self.agents["steward"].script = script
        self.send(key="feishu:1")
        await self.run_inbox(MAIN)
        self.assertIsInstance(found[0], Event)
        self.assertIsInstance(found[1], ForwardRefused)
        self.assertEqual([e.payload["text"] for e in self.queued(f"{SDE}:issue-7")], ["first"])

    async def test_an_inbox_taken_by_another_run_meanwhile_is_not_given_a_second_task(self) -> None:
        def script(_e: Sequence[Event], _s: SessionRef | None, caps: RunCapabilities) -> RunOutcome:
            caps.forward_to_inbox(f"{SDE}:issue-7", "from the main inbox", target_agent="sde")
            # The group's Steward finished first, with a task of its own for the same inbox.
            self.inbox.append(Event(inbox_id=f"{SDE}:issue-7", source="agent:forward", external_id="other",
                                    correlation_key="group-key", payload={"text": "from the group"}))
            return Silent()

        self.agents["steward"].script = script
        self.send(key="feishu:1", reply_channel="feishu", reply_target="oc_1")
        await self.run_inbox(MAIN)
        self.assertEqual([e.payload["text"] for e in self.queued(f"{SDE}:issue-7")], ["from the group"])
        [notice] = self.sent("forward_refused")
        self.assertIn("meanwhile", notice.content)

    async def test_a_task_sent_with_no_key_gets_one_and_can_be_added_to(self) -> None:
        def script(_e: Sequence[Event], _s: SessionRef | None, caps: RunCapabilities) -> RunOutcome:
            caps.forward_to_inbox(f"{SDE}:issue-8", "build it", target_agent="sde")
            return Silent()

        self.agents["steward"].script = script
        self.send()
        await self.run_inbox(MAIN)
        [queued] = self.queued(f"{SDE}:issue-8")
        assert queued.correlation_key is not None
        added = await self.steward_forwards(target_inbox=f"{SDE}:issue-8", text="and this",
                                            continues=queued.correlation_key)
        self.assertIsInstance(added, Event)

    async def test_work_owed_back_under_the_key_of_a_task_in_a_standing_queue_is_a_new_task(self) -> None:
        found: list[ForwardRefused] = []

        def script(_e: Sequence[Event], _s: SessionRef | None, caps: RunCapabilities) -> RunOutcome:
            try:
                caps.forward_to_inbox(SDE, "do it", target_agent="sde", return_to=MAIN)
            except ForwardRefused as exc:
                found.append(exc)
            return Silent()

        self.open_task(SDE, "task-old")
        self.agents["steward"].script = script
        queue_into(self.handler, inbox_id=MAIN, source="switchboard:feishu", external_id="m1",
                   payload={"text": "ask sde"}, correlation_key="task-old")
        await self.run_inbox(MAIN)
        [refused] = found
        self.assertIn("standing queue", str(refused))
