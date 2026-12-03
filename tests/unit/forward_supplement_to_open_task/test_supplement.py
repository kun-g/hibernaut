# The Steward judges an event to add to an open task: running, it joins the task's session; ended, it is new work.
from collections.abc import Sequence

from agent_runtime.core.models import (
    FORWARD_SOURCE,
    Emit,
    Event,
    ForwardRefused,
    RunOutcome,
    SessionRef,
    Silent,
    Suspend,
)
from agent_runtime.core.ports import RunCapabilities
from tests.support.inbox_forwarding import MAIN, SDE
from tests.support.one_task_per_inbox import TASK, OneTaskCase


class SupplementTests(OneTaskCase):
    async def start_task(self) -> str:
        forwarded = await self.steward_forwards(target_inbox=TASK, text="build it", target_agent="sde")
        assert isinstance(forwarded, Event), forwarded
        assert forwarded.correlation_key is not None
        self.agents["sde"].script = lambda _e, _s, _c: Suspend(request_id="r", prompt="?", session_checkpoint="")
        await self.run_inbox(TASK)
        return forwarded.correlation_key

    async def test_more_of_a_running_task_joins_its_session(self) -> None:
        key = await self.start_task()
        added = await self.steward_forwards(target_inbox=TASK, text="also reject zero", continues=key)
        assert isinstance(added, Event), added
        self.assertEqual(added.correlation_key, key)
        self.agents["sde"].script = lambda _e, _s, _c: Emit(messages=("done",))
        await self.run_inbox(TASK)
        runs = self.agents["sde"].runs
        self.assertEqual([e.payload["text"] for events, _ in runs for e in events], ["build it", "also reject zero"])
        self.assertEqual(len({s.session_id for _, s in runs if s is not None}), 1)
        self.assertEqual(len(self.sessions.list_sessions(inbox_id=TASK)), 1)

    async def test_more_of_an_ended_task_is_refused_and_goes_as_a_new_task(self) -> None:
        key = await self.start_task()
        [session] = self.sessions.list_sessions(inbox_id=TASK)
        self.sessions.close_session(session.session_id)
        refused = await self.steward_forwards(target_inbox=TASK, text="also reject zero", continues=key)
        assert isinstance(refused, ForwardRefused)
        self.assertIn("not an open task", str(refused))
        self.assertIn("new work", str(refused))
        again = await self.steward_forwards(target_inbox=f"{SDE}:issue-42-zero", text="reject zero",
                                            target_agent="sde")
        self.assertIsInstance(again, Event)

    async def test_it_names_an_open_task_of_another_inbox(self) -> None:
        key = await self.start_task()
        for target in (MAIN, f"{SDE}:issue-99"):
            with self.subTest(target=target):
                refused = await self.steward_forwards(target_inbox=target, text="x", continues=key)
                self.assertIsInstance(refused, ForwardRefused)

    async def test_a_steward_that_owes_a_result_adds_to_the_task_and_still_answers_itself(self) -> None:
        key = await self.start_task()
        found: list[Event] = []

        def script(_e: Sequence[Event], _s: SessionRef | None, caps: RunCapabilities) -> RunOutcome:
            found.append(caps.forward_to_inbox(target_inbox=TASK, text="more of it", continues=key))
            return Silent()

        self.agents["steward"].script = script
        asker = f"{SDE}:asker"
        self.inbox.append(Event(inbox_id=MAIN, source=FORWARD_SOURCE, external_id="asked", correlation_key="ask-1",
                                payload={"text": "add more to the task", "return_to": asker, "forwarded_from": asker,
                                         "hop_count": 1, "delegation_id": "asked"}))
        await self.run_inbox(MAIN)
        [added] = found
        self.assertEqual(added.correlation_key, key)
        self.assertNotIn("return_to", added.payload)
        [steward] = [s for s in self.sessions.list_sessions(inbox_id=MAIN) if s.correlation_key == "ask-1"]
        assert steward.forward is not None
        self.assertEqual(steward.forward.return_to, asker)
