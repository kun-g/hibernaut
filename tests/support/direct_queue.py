from __future__ import annotations

from typing import Any

from agent_runtime.core.models import Event
from agent_runtime.engine.handler import EventHandler, IngestResult


def queue_into(
    handler: EventHandler,
    *,
    inbox_id: str,
    source: str,
    external_id: str,
    payload: dict[str, Any],
    session_id: str | None = None,
    correlation_key: str | None = None,
) -> IngestResult:
    # Work put straight into an inbox, as Hibernaut queues its own: for tests of what happens there, not of where an
    # event from outside goes (engine.intake).
    return handler.queue(Event(inbox_id=inbox_id, source=source, external_id=external_id, payload=payload,
                               session_id=session_id, correlation_key=correlation_key))
