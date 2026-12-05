from __future__ import annotations

import json
from dataclasses import asdict
from typing import Any, cast

from agent_runtime.core.models import MAX_FORWARD_HOPS, ForwardSpec, HeldReturn, TaskLink


def task_link_to_json(link: TaskLink | None) -> str | None:
    if link is None:
        return None
    data: dict[str, Any] = {"task_id": link.task_id, "trace_id": link.trace_id, "hop_count": link.hop_count}
    if link.released:
        data["released"] = True
    return json.dumps(data)


def task_link_from_json(raw: object) -> TaskLink | None:
    if not raw:
        return None
    data = json.loads(str(raw))
    if not isinstance(data, dict):
        return None
    fields = cast(dict[str, Any], data)
    task_id, trace_id, hop_count = fields.get("task_id"), fields.get("trace_id"), fields.get("hop_count")
    if not isinstance(task_id, str) or not task_id:
        return None
    return TaskLink(
        task_id=task_id,
        trace_id=trace_id if isinstance(trace_id, str) else None,
        hop_count=hop_count if isinstance(hop_count, int) and not isinstance(hop_count, bool) else None,
        released=fields.get("released") is True,
    )


def forward_to_json(spec: ForwardSpec | None) -> str | None:
    return json.dumps(asdict(spec), ensure_ascii=False) if spec is not None else None


def forward_from_json(raw: object, inbox_id: str) -> ForwardSpec | None:
    if not raw:
        return None
    # An unreadable record must not hand the session a fresh hop allowance.
    spent = ForwardSpec(target_inbox=inbox_id, hop_count=MAX_FORWARD_HOPS)
    try:
        data = json.loads(str(raw))
    except json.JSONDecodeError:
        return spent
    if not isinstance(data, dict):
        return spent
    item = cast(dict[str, Any], data)

    def text(key: str) -> str | None:
        value = item.get(key)
        return value if isinstance(value, str) and value else None

    def texts(key: str) -> tuple[str, ...]:
        value = item.get(key)
        return tuple(map(str, cast(list[object], value))) if isinstance(value, list) else ()

    def pairs(key: str) -> tuple[tuple[str, str], ...]:
        value = item.get(key)
        rows = cast(list[object], value) if isinstance(value, list) else []
        return tuple((str(cast(list[object], row)[0]), str(cast(list[object], row)[1])) for row in rows
                     if isinstance(row, list) and len(cast(list[object], row)) == 2)

    def count(key: str, fallback: int) -> int:
        value = item.get(key)
        return value if isinstance(value, int) and not isinstance(value, bool) and value >= 0 else fallback

    return ForwardSpec(
        target_inbox=text("target_inbox") or inbox_id,
        target_agent=text("target_agent"),
        return_to=text("return_to"),
        hop_count=count("hop_count", MAX_FORWARD_HOPS),
        forwarded_from=text("forwarded_from"),
        question_parents=texts("question_parents"), question_inbox=text("question_inbox"),
        parent_session_id=text("parent_session_id"),
        trace_id=text("trace_id") or "",
        parent_event_id=text("parent_event_id") or "",
        reply_channel=text("reply_channel"),
        reply_target=text("reply_target"),
        origin_key=text("origin_key"),
        task_key=text("task_key"),
        return_key=text("return_key"),
        delegation_id=text("delegation_id"),
        work_key=text("work_key"),
        from_person=item.get("from_person") is True,
        pending_returns=texts("pending_returns"),
        cancelled_returns=texts("cancelled_returns"),
        settled_returns=pairs("settled_returns"),
        handed_on=item.get("handed_on") is True,
        closed=item.get("closed") is True,
        continued_in=text("continued_in"),
        replayed=item.get("replayed") is True,
        owed_failures=texts("owed_failures"),
        held=_held_from_json(item.get("held")),
    )


def _held_from_json(raw: object) -> HeldReturn | None:
    if not isinstance(raw, dict):
        return None
    item = cast(dict[str, Any], raw)
    payload, fields = item.get("payload"), item.get("task_fields")
    if not isinstance(payload, dict) or not item.get("external_id"):
        return None
    return HeldReturn(
        agent_id=str(item.get("agent_id") or ""),
        external_id=str(item["external_id"]),
        payload=cast(dict[str, Any], payload),
        reason=str(item.get("reason") or ""),
        task_fields=cast(dict[str, Any], fields) if isinstance(fields, dict) else {},
    )
