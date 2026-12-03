# A project whose main inbox has a Steward: events from outside go through intake (engine.intake), and every other
# project inbox holds one task.
from __future__ import annotations

import re
from collections.abc import Sequence
from typing import Any

from agent_runtime.core.models import Event, ForwardRefused, InboxBinding, InboxRoute, RunOutcome, SessionRef, Silent
from agent_runtime.core.ports import RunCapabilities
from agent_runtime.engine.handler import EventHandler, IngestResult
from agent_runtime.engine.intake import INTAKE_KEYS, admit
from tests.support.inbox_forwarding import BINDINGS, MAIN, OTHER, SDE, ForwardCase

GROUP = f"{MAIN}:chat"
TASK = f"{SDE}:issue-42"
ISSUE = "github:kun-g/hibernaut#42"
_BINDINGS = (
    *BINDINGS.values(),
    InboxBinding(inbox=GROUP, default_agent="steward", agents=("steward",)),
)


def task_routes(inbox_id: str) -> InboxRoute | None:
    if inbox_id == OTHER:
        return InboxRoute(project="other", main_inbox=OTHER, entrance=True)
    if inbox_id != MAIN and not inbox_id.startswith(f"{MAIN}:"):
        return None
    binding = next((b for b in _BINDINGS if re.fullmatch(b.inbox, inbox_id)), None)
    return InboxRoute(project="hibernaut", binding=binding, has_bindings=True, main_inbox=MAIN,
                      entrance=inbox_id in (MAIN, GROUP))


class OneTaskCase(ForwardCase):
    def setUp(self) -> None:
        super().setUp()
        self.route_of = task_routes
        self.handler = EventHandler(self.inbox)
        self.handler.triage(
            lambda event: admit(event, routes=task_routes, sessions=self.sessions, inbox=self.inbox), INTAKE_KEYS
        )
        self.readmit = self.handler.readmit
        self._sent = 0

    def send(self, inbox_id: str = MAIN, *, key: str | None = None, session_id: str | None = None,
             **payload: Any) -> IngestResult:
        # An event from outside, through the one public entrance.
        self._sent += 1
        return self.handler.ingest(inbox_id=inbox_id, source="switchboard:github", external_id=f"x{self._sent}",
                                   payload={"text": f"event {self._sent}", **payload}, correlation_key=key,
                                   session_id=session_id)

    def open_task(self, inbox_id: str = TASK, key: str = ISSUE, *, status: str = "active",
                  agent: str = "sde") -> SessionRef:
        session = SessionRef(session_id=f"s-{inbox_id}-{key}", inbox_id=inbox_id, executor_id=agent,
                             correlation_key=key, status=status, work_key=key)
        self.sessions.save(session)
        return session

    async def steward_forwards(self, **call: Any) -> Event | ForwardRefused:
        # One Run of the Steward at the main inbox, making one forward.
        found: list[Event | ForwardRefused] = []

        def script(_e: Sequence[Event], _s: SessionRef | None, caps: RunCapabilities) -> RunOutcome:
            try:
                found.append(caps.forward_to_inbox(**call))
            except ForwardRefused as exc:
                found.append(exc)
            return Silent()

        self.agents["steward"].script = script
        self.send(text="a request for the steward", key=f"feishu:{self._sent}")
        await self.run_inbox(MAIN)
        [result] = found
        return result
