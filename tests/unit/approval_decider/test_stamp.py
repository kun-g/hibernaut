from __future__ import annotations

import unittest

from agent_runtime.adapters.executor_cli.steward import decider
from agent_runtime.core.models import Event
from agent_runtime.engine.handler import DECIDED_BY_KEY, EventHandler


class _Inbox:
    def __init__(self) -> None:
        self.events: list[Event] = []

    def append(self, event: Event) -> tuple[Event, bool]:
        self.events.append(event)
        return event, False


class StampTests(unittest.TestCase):
    # Who clicked an approval card is known only from Switchboard's verified Feishu event; nobody can say it for them.
    def setUp(self) -> None:
        self.inbox = _Inbox()
        self.handler = EventHandler(self.inbox)  # type: ignore[arg-type]

    def ingest(self, payload: dict[str, object], decided_by: str | None = None) -> Event:
        self.handler.ingest(inbox_id="proj:a", source="http", external_id=str(len(self.inbox.events)),
                            payload=dict(payload), decided_by=decided_by)
        return self.inbox.events[-1]

    def test_a_caller_cannot_name_the_decider(self) -> None:
        event = self.ingest({"approval_request_id": "r1", "approved": True, DECIDED_BY_KEY: "ou_kun"})
        self.assertNotIn(DECIDED_BY_KEY, event.payload)
        self.assertIsNone(decider(event))

    def test_the_verified_click_carries_its_decider(self) -> None:
        event = self.ingest({"approval_request_id": "r1", "approved": True, DECIDED_BY_KEY: "ou_forged"},
                            decided_by="ou_kun")
        self.assertEqual(event.payload[DECIDED_BY_KEY], "ou_kun")
        self.assertEqual(decider(event), "ou_kun")


if __name__ == "__main__":
    unittest.main()
