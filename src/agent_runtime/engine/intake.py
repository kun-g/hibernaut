from __future__ import annotations

from collections.abc import Callable, Iterable
from dataclasses import dataclass, replace
from typing import cast

from agent_runtime.core.models import FORWARD_SOURCE, Event, InboxRoute, SessionRef, is_session_close
from agent_runtime.core.ports import InboxPort, SessionStorePort
from agent_runtime.engine.handler import decides

# Where the sender of an event from outside wanted it, kept on an event that went to the main inbox instead: what the
# Steward reads as a hint.
REQUESTED_INBOX_KEY = "requested_inbox"
REQUESTED_AGENT_KEY = "requested_agent"
# The key of the open task an event from outside was sent straight to.
FOR_TASK_KEY = "for_task"
# Payload keys a caller cannot set itself: only Hibernaut says where an event was meant to go.
INTAKE_KEYS = (REQUESTED_INBOX_KEY, REQUESTED_AGENT_KEY, FOR_TASK_KEY)
_OPEN = ("active", "suspended")
_SUMMARY_CHARS = 200

Routes = Callable[[str], InboxRoute | None]


@dataclass(frozen=True, slots=True)
class OpenTask:
    inbox_id: str
    key: str
    # active or suspended, or queued: sent there and not started yet.
    status: str
    agent_id: str | None
    title: str
    summary: str
    updated_at: str


def task_inbox(route: InboxRoute | None) -> bool:
    # A project inbox that holds one task, as opposed to an entrance where a Steward triages.
    return route is not None and bool(route.main_inbox) and not route.entrance


def role_queue(inbox_id: str, route: InboxRoute | None) -> bool:
    # proj:<p>:<role>, one segment below the main inbox: a standing queue of old, which takes no new task.
    if not task_inbox(route):
        return False
    assert route is not None
    rest = inbox_id.removeprefix(f"{route.main_inbox}:")
    return rest != inbox_id and ":" not in rest


def _text(value: object) -> str:
    return value.strip() if isinstance(value, str) else ""


def _summary(event: Event | None) -> tuple[str, str]:
    # (title, the first sentence of the task)
    if event is None:
        return "", ""
    payload = event.payload
    title = _text(payload.get("title")) or _text(payload.get("subject"))
    body = _text(payload.get("text")) or _text(payload.get("body"))
    # The first line of text, past headings and rules.
    lines = (part.strip().lstrip("-*> ").strip() for part in body.splitlines() if not part.lstrip().startswith("#"))
    line = next((part for part in lines if part.strip("-*_= ")), "")
    sentence = line.split("。", 1)[0].split(". ", 1)[0]
    if len(sentence) > _SUMMARY_CHARS:
        sentence = sentence[: _SUMMARY_CHARS - 1] + "…"
    return title, sentence


def _agent(event: Event) -> str | None:
    found = event.payload.get("agent_id") or event.payload.get("executor_id")
    return found if isinstance(found, str) and found else None


def open_tasks(
    *, project: str, routes: Routes, sessions: SessionStorePort, inbox: InboxPort, key: str | None = None
) -> list[OpenTask]:
    # The tasks of a project that have not ended, newest first: a session still active or suspended in a task inbox, or
    # work sent to one that has not started.
    def ours(inbox_id: str) -> bool:
        route = routes(inbox_id)
        return task_inbox(route) and route is not None and route.project == project

    # A key names a task by its own key, or by its worktree's, which is what a review names.
    found: list[SessionRef] = [
        s for status in _OPEN for s in sessions.list_sessions(status=status)
        if s.correlation_key and ours(s.inbox_id) and key in (None, s.correlation_key, s.work_key)
    ]
    firsts = inbox.first_events([s.session_id for s in found])
    tasks: list[OpenTask] = []
    seen: set[tuple[str, str]] = set()
    for session in found:
        key_of = cast(str, session.correlation_key)
        seen.add((session.inbox_id, key_of))
        title, summary = _summary(firsts.get(session.session_id))
        tasks.append(OpenTask(session.inbox_id, key_of, session.status, session.agent_id, title, summary,
                              session.updated_at))
    for event in inbox.list_queued(key):
        if not event.correlation_key or (event.inbox_id, event.correlation_key) in seen or not ours(event.inbox_id):
            continue
        seen.add((event.inbox_id, event.correlation_key))
        title, summary = _summary(event)
        tasks.append(OpenTask(event.inbox_id, event.correlation_key, "queued", _agent(event), title, summary,
                              event.occurred_at))
    tasks.sort(key=lambda task: task.updated_at, reverse=True)
    return tasks


def _keys(event: Event) -> Iterable[str]:
    # What names the task an event belongs to: the task a review is of, then the event's own key.
    review_of = _text(event.payload.get("review_of"))
    return [found for found in (review_of, event.correlation_key) if found]


def admit(event: Event, *, routes: Routes, sessions: SessionStorePort, inbox: InboxPort) -> Event:
    # Where an event from outside is queued. An event of a project goes to the inbox of the open task its key names, with
    # no Steward in between; any other goes to an entrance, its main inbox unless it came to a project group's inbox.
    # A decision on a request, and what names an open session of its inbox, stay where they were sent.
    route = routes(event.inbox_id)
    if route is None or not route.main_inbox or decides(event.payload):
        return event
    if is_session_close(event) and (event.session_id or event.payload.get("session_id")):
        # A close request names the session it ends: one that ended already stays ended, and no later session that
        # took its key is closed instead.
        return event
    if event.session_id:
        named = sessions.get(event.session_id)
        if named is not None and named.inbox_id == event.inbox_id and named.status in _OPEN:
            # More of that task: if it ends before this runs, the worker sends this to the Steward as new work.
            return _for_task(event, event.inbox_id, named.correlation_key or named.session_id, named.session_id) if (
                task_inbox(route)) else event
        # A session that has ended, or never was: the event is new work, and naming one opens no inbox to it.
        event = replace(event, session_id=None)
    earlier = [found for found in inbox.inboxes_of(event.source, event.external_id)
               if (there := routes(found)) is not None and there.project == route.project]
    if earlier:
        # Sent again: it goes where it went the first time, which drops it as a duplicate.
        return replace(event, inbox_id=earlier[0])
    if route.entrance and event.inbox_id != route.main_inbox:
        # A project group's inbox: its people reach other agents only through its Steward.
        return event
    for key in _keys(event):
        places: dict[str, tuple[str, str | None]] = {
            task.inbox_id: (key, None)
            for task in open_tasks(project=route.project, routes=routes, sessions=sessions, inbox=inbox, key=key)}
        # What the Steward added to a running task once, from this issue or thread, goes on into that task's session.
        for there, task_key in inbox.continued_from(key):
            added = sessions.find_by_correlation_key(there, task_key)
            if added is not None and task_inbox(found := routes(there)) and (
                    found is not None and found.project == route.project):
                places.setdefault(there, (task_key, added.session_id))
        if len(places) == 1:
            [(there, (task_key, session_id))] = places.items()
            return _for_task(event, there, task_key, session_id)
        if places:
            # Several tasks share the key: the Steward tells which one this is.
            break
    if route.entrance or is_session_close(event):
        return event
    return to_entrance(event, route.main_inbox)


def _for_task(event: Event, inbox_id: str, key: str, session_id: str | None = None) -> Event:
    # The task's own agent goes on with it; only a review hands it to the reviewer the event names. An event whose own
    # key is not the task's joins the task's session by its id, and keeps its key for the answer.
    payload = dict(event.payload)
    if not _text(payload.get("review_of")):
        agent = _agent(event)
        payload = {k: v for k, v in payload.items() if k not in ("agent_id", "executor_id")}
        if agent is not None:
            payload[REQUESTED_AGENT_KEY] = agent
    payload[FOR_TASK_KEY] = key
    return replace(event, inbox_id=inbox_id, payload=payload, session_id=session_id or event.session_id)


def task_of(event: Event) -> str | None:
    found = event.payload.get(FOR_TASK_KEY)
    return found if isinstance(found, str) and found else event.correlation_key


def for_triage(event: Event, steward: str) -> Event:
    # An event at an entrance runs its Steward, whatever agent the sender or the inbox's rules would pick: the one it
    # named is a hint. What names a session, decides a request or is sent to a task is left as it is.
    if event.session_id or decides(event.payload) or is_session_close(event) or event.payload.get(FOR_TASK_KEY):
        return event
    sender = _agent(event)
    payload = {k: v for k, v in event.payload.items() if k not in ("agent_id", "executor_id")}
    if sender is not None and sender != steward:
        payload.setdefault(REQUESTED_AGENT_KEY, sender)
    payload["agent_id"] = steward
    return replace(event, payload=payload)


def adds_to_task(event: Event) -> bool:
    # Sent as more of an open task: by the Steward with continues, or by intake for the task its key named.
    if event.source == FORWARD_SOURCE:
        return event.payload.get("supplement") is True
    return bool(event.payload.get(FOR_TASK_KEY))


def to_entrance(event: Event, main_inbox: str) -> Event:
    # The event at the main inbox, where it was meant to go and whom it named kept as a hint for the Steward.
    payload = {k: v for k, v in event.payload.items() if k not in ("agent_id", "executor_id", FOR_TASK_KEY)}
    payload[REQUESTED_INBOX_KEY] = event.inbox_id
    agent = _agent(event)
    if agent is not None:
        payload[REQUESTED_AGENT_KEY] = agent
    return replace(event, inbox_id=main_inbox, payload=payload)
