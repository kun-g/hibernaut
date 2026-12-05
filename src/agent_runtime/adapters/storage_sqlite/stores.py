from __future__ import annotations

import json
import sqlite3
import time
from collections.abc import Callable, Collection, Sequence
from dataclasses import dataclass, replace
from datetime import datetime, UTC
from typing import Any, cast

from agent_runtime.adapters.session_json import forward_from_json, forward_to_json, task_link_from_json, task_link_to_json
from agent_runtime.adapters.storage_sqlite.db import SQLiteDatabase
from agent_runtime.core.models import (
    ADVICE_SOURCE,
    CONFIG_TIMER_PREFIX,
    FORWARD_SOURCE,
    ConfiguredTimer,
    Event,
    EventStatus,
    OutboxMessage,
    OutboxStatus,
    QUESTION_SOURCE,
    REJECTION_SOURCE,
    SessionRef,
    SessionStatus,
    TimerKind,
    TimerSpec,
    TimerStatus,
    new_id,
    to_utc_iso,
    utc_now_iso,
)


@dataclass(frozen=True, slots=True)
class EventDiagnostics:
    # How often the event was claimed (survives restarts) and the last executor failure.
    attempts: int
    last_error: str | None


# Matches the expression index idx_inbox_origin.
_ORIGIN_KEY = "json_extract(payload_json, '$.origin_key')"
_EVENT_COLUMNS = """event_id, inbox_id, source, external_id, occurred_at,
                   payload_json, session_id, correlation_key, status, seq"""


class SQLiteInboxAdapter:
    def __init__(self, db: SQLiteDatabase) -> None:
        self._db = db

    @staticmethod
    def _row_to_event(row: Any) -> Event:
        return Event(
            event_id=str(row["event_id"]),
            inbox_id=str(row["inbox_id"]),
            source=str(row["source"]),
            external_id=str(row["external_id"]),
            occurred_at=str(row["occurred_at"]),
            payload=json.loads(str(row["payload_json"])),
            session_id=row["session_id"],
            correlation_key=row["correlation_key"],
            status=cast(EventStatus, str(row["status"])),
            seq=int(row["seq"]),
        )

    def append(self, event: Event) -> tuple[Event, bool]:
        with self._db.transaction() as conn:
            existing = conn.execute(
                """
                SELECT 1 FROM event_inbox
                WHERE inbox_id = ? AND source = ? AND external_id = ? AND status != 'dropped'
                LIMIT 1
                """,
                (event.inbox_id, event.source, event.external_id),
            ).fetchone()

            is_duplicate = existing is not None
            status: EventStatus = "dropped" if is_duplicate else "pending"
            stored = replace(event, status=status)
            cursor = conn.execute(
                """
                INSERT INTO event_inbox (
                    event_id, inbox_id, source, external_id, occurred_at,
                    payload_json, session_id, correlation_key, status
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    stored.event_id,
                    stored.inbox_id,
                    stored.source,
                    stored.external_id,
                    stored.occurred_at,
                    json.dumps(stored.payload, ensure_ascii=False),
                    stored.session_id,
                    stored.correlation_key,
                    stored.status,
                ),
            )
        return replace(stored, seq=cursor.lastrowid), is_duplicate

    def has_approval_reply(self, inbox_id: str, request: str) -> bool:
        return self._db.fetchone("SELECT 1 FROM event_inbox WHERE inbox_id = ? AND status IN ('pending', 'processing') "
                                 "AND json_extract(payload_json, '$.approval_request_id') = ? "
                                 "AND json_type(payload_json, '$.approved') IN ('true', 'false') LIMIT 1",
                                 (inbox_id, request)) is not None

    def approval_rejections(self, after: int) -> list[tuple[int, str]]:
        # The accepted decision itself is the report record, including when the process restarts before the next patrol.
        rows = self._db.fetchall("SELECT seq, inbox_id, external_id, payload_json FROM event_inbox "
                                 "WHERE source = ? AND seq > ? AND status NOT IN ('dropped', 'failed') ORDER BY seq",
                                 (REJECTION_SOURCE, after))
        lines: list[tuple[int, str]] = []
        for row in rows:
            data = json.loads(row["payload_json"])
            task = data.get("task") or row["inbox_id"]
            reason = " ".join(str(data["comment"]).split())
            lines.append((int(row["seq"]), f"{task}（审批 {row['external_id']}）：已拒绝，保留改动。{reason}"))
        return lines

    def consultation(self, request_id: str) -> tuple[str, str] | None:
        # Where a dispatcher consultation on this approval stands: ("open", inbox) while a question to any dispatcher
        # up the chain, or the advice it sent back, is queued or running there; ("asked", last dispatcher) once all of
        # it is settled; None if none was ever asked.
        rows = self._db.fetchall(
            "SELECT inbox_id, source, status FROM event_inbox WHERE status != 'dropped' "
            "AND ((source = ? AND substr(external_id, 1, ?) = ?) OR (source = ? AND external_id = ?)) ORDER BY seq DESC",
            (QUESTION_SOURCE, len(request_id) + 1, f"{request_id}:", ADVICE_SOURCE, request_id),
        )
        open_row = next((row for row in rows if row["status"] in ("pending", "processing")), None)
        if open_row is not None:
            return "open", str(open_row["inbox_id"])
        asked = next((row for row in rows if row["source"] == QUESTION_SOURCE), None)
        return None if asked is None else ("asked", str(asked["inbox_id"]))

    def has_open_event(self, inbox_id: str, source: str, external_id: str) -> bool:
        row = self._db.fetchone(
            """
            SELECT 1 FROM event_inbox
            WHERE inbox_id = ? AND source = ? AND external_id = ? AND status IN ('pending', 'processing')
            LIMIT 1
            """,
            (inbox_id, source, external_id),
        )
        return row is not None

    def fetch_pending(self, inbox_id: str) -> list[Event]:
        rows = self._db.fetchall(
            f"""
            SELECT {_EVENT_COLUMNS}
            FROM event_inbox
            WHERE inbox_id = ? AND status = 'pending'
            ORDER BY seq ASC
            """,
            (inbox_id,),
        )
        return [self._row_to_event(row) for row in rows]

    def pending_inbox_ids(self) -> list[str]:
        rows = self._db.fetchall(
            "SELECT inbox_id FROM event_inbox WHERE status = 'pending' GROUP BY inbox_id ORDER BY MIN(seq)"
        )
        return [str(row["inbox_id"]) for row in rows]

    def fetch_processing(self, inbox_id: str) -> list[Event]:
        rows = self._db.fetchall(
            f"""
            SELECT {_EVENT_COLUMNS}
            FROM event_inbox
            WHERE inbox_id = ? AND status = 'processing'
            ORDER BY seq ASC
            """,
            (inbox_id,),
        )
        return [self._row_to_event(row) for row in rows]

    def list_queued(self, correlation_key: str | None = None) -> list[Event]:
        rows = self._db.fetchall(
            f"""
            SELECT {_EVENT_COLUMNS}
            FROM event_inbox
            WHERE status IN ('pending', 'processing') AND (? IS NULL OR correlation_key = ?)
            ORDER BY seq ASC
            """,
            (correlation_key, correlation_key),
        )
        return [self._row_to_event(row) for row in rows]

    def inboxes_of(self, source: str, external_id: str) -> list[str]:
        rows = self._db.fetchall(
            "SELECT inbox_id FROM event_inbox WHERE source = ? AND external_id = ? ORDER BY seq ASC",
            (source, external_id),
        )
        return list(dict.fromkeys(str(row["inbox_id"]) for row in rows))

    def continued_from(self, origin_key: str) -> list[tuple[str, str]]:
        rows = self._db.fetchall(
            f"""
            SELECT DISTINCT inbox_id, correlation_key FROM event_inbox
            WHERE {_ORIGIN_KEY} = ? AND source = ? AND json_extract(payload_json, '$.supplement') = 1
              AND correlation_key IS NOT NULL
            """,
            (origin_key, FORWARD_SOURCE),
        )
        return [(str(row["inbox_id"]), str(row["correlation_key"])) for row in rows]

    def first_events(self, session_ids: Collection[str]) -> dict[str, Event]:
        found: dict[str, Event] = {}
        ids = list(dict.fromkeys(session_ids))
        # 500 stays under SQLite's smallest default bound-parameter limit (999).
        for start in range(0, len(ids), 500):
            part = ids[start : start + 500]
            placeholders = ",".join("?" for _ in part)
            rows = self._db.fetchall(
                f"""
                SELECT {_EVENT_COLUMNS}
                FROM event_inbox
                WHERE seq IN (
                    SELECT MIN(seq) FROM event_inbox WHERE session_id IN ({placeholders}) GROUP BY session_id
                )
                """,
                tuple(part),
            )
            for row in rows:
                event = self._row_to_event(row)
                if event.session_id is not None:
                    found[event.session_id] = event
        return found

    def events_by_id(self, event_ids: Collection[str]) -> dict[str, Event]:
        found: dict[str, Event] = {}
        ids = list(dict.fromkeys(event_ids))
        for start in range(0, len(ids), 500):
            part = ids[start : start + 500]
            placeholders = ",".join("?" for _ in part)
            rows = self._db.fetchall(
                f"SELECT {_EVENT_COLUMNS} FROM event_inbox WHERE event_id IN ({placeholders})", tuple(part)
            )
            for row in rows:
                event = self._row_to_event(row)
                found[event.event_id] = event
        return found

    def claim_pending(self, inbox_id: str, event_ids: Collection[str] | None = None) -> list[Event]:
        wanted = set(event_ids) if event_ids is not None else None
        with self._db.transaction() as conn:
            rows = conn.execute(
                f"""
                SELECT {_EVENT_COLUMNS}
                FROM event_inbox
                WHERE inbox_id = ? AND status = 'pending'
                ORDER BY seq ASC
                """,
                (inbox_id,),
            ).fetchall()
            if wanted is not None:
                rows = [row for row in rows if str(row["event_id"]) in wanted]
            if not rows:
                return []
            ids = [str(row["event_id"]) for row in rows]
            chunk = max(1, conn.getlimit(sqlite3.SQLITE_LIMIT_VARIABLE_NUMBER))
            for start in range(0, len(ids), chunk):
                part = ids[start : start + chunk]
                placeholders = ",".join("?" for _ in part)
                conn.execute(
                    f"""
                    UPDATE event_inbox
                    SET status = 'processing', attempts = attempts + 1
                    WHERE event_id IN ({placeholders})
                    """,
                    tuple(part),
                )
            return [replace(self._row_to_event(row), status="processing") for row in rows]

    def bind_session(self, event_ids: Sequence[str], session_id: str) -> None:
        if not event_ids:
            return
        ids = list(event_ids)
        with self._db.transaction() as conn:
            chunk = max(1, conn.getlimit(sqlite3.SQLITE_LIMIT_VARIABLE_NUMBER) - 1)
            for start in range(0, len(ids), chunk):
                part = ids[start : start + chunk]
                placeholders = ",".join("?" for _ in part)
                conn.execute(
                    f"UPDATE event_inbox SET session_id = ? WHERE event_id IN ({placeholders})",
                    (session_id, *part),
                )

    def requeue_processing(self, event_ids: Sequence[str]) -> None:
        if not event_ids:
            return
        ids = list(event_ids)
        with self._db.transaction() as conn:
            chunk = max(1, conn.getlimit(sqlite3.SQLITE_LIMIT_VARIABLE_NUMBER))
            for start in range(0, len(ids), chunk):
                part = ids[start : start + chunk]
                placeholders = ",".join("?" for _ in part)
                conn.execute(
                    f"""
                    UPDATE event_inbox
                    SET status = 'pending'
                    WHERE event_id IN ({placeholders}) AND status = 'processing'
                    """,
                    tuple(part),
                )

    def list_events(
        self,
        *,
        inbox_id: str | None = None,
        status: str | None = None,
        limit: int = 50,
    ) -> list[Event]:
        clauses: list[str] = []
        params: list[Any] = []
        if inbox_id:
            clauses.append("inbox_id = ?")
            params.append(inbox_id)
        if status:
            clauses.append("status = ?")
            params.append(status)
        where = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        params.append(max(1, min(limit, 500)))
        rows = self._db.fetchall(
            f"""
            SELECT {_EVENT_COLUMNS}
            FROM event_inbox
            {where}
            ORDER BY seq DESC
            LIMIT ?
            """,
            tuple(params),
        )
        return [self._row_to_event(row) for row in rows]

    def diagnostics(self, event_ids: Sequence[str]) -> dict[str, EventDiagnostics]:
        result: dict[str, EventDiagnostics] = {}
        ids = list(event_ids)
        if not ids:
            return result
        # 500 stays under SQLite's smallest default bound-parameter limit (999).
        for start in range(0, len(ids), 500):
            part = ids[start : start + 500]
            placeholders = ",".join("?" for _ in part)
            rows = self._db.fetchall(
                f"SELECT event_id, attempts, last_error FROM event_inbox WHERE event_id IN ({placeholders})",
                tuple(part),
            )
            for row in rows:
                result[str(row["event_id"])] = EventDiagnostics(
                    attempts=int(row["attempts"]),
                    last_error=row["last_error"],
                )
        return result

    def mark_done(self, event_ids: Sequence[str]) -> None:
        if not event_ids:
            return
        ids = list(event_ids)
        with self._db.transaction() as conn:
            # Chunk under SQLite's bound-parameter limit; one transaction keeps the ack atomic.
            chunk = max(1, conn.getlimit(sqlite3.SQLITE_LIMIT_VARIABLE_NUMBER))
            for start in range(0, len(ids), chunk):
                part = ids[start : start + chunk]
                placeholders = ",".join("?" for _ in part)
                conn.execute(
                    f"UPDATE event_inbox SET status = 'done' WHERE event_id IN ({placeholders})",
                    tuple(part),
                )

    def mark_failed(self, event_ids: Sequence[str], error: str) -> None:
        if not event_ids:
            return
        ids = list(event_ids)
        with self._db.transaction() as conn:
            chunk = max(1, conn.getlimit(sqlite3.SQLITE_LIMIT_VARIABLE_NUMBER) - 1)
            for start in range(0, len(ids), chunk):
                part = ids[start : start + chunk]
                placeholders = ",".join("?" for _ in part)
                conn.execute(
                    f"""
                    UPDATE event_inbox
                    SET status = 'failed', last_error = ?
                    WHERE event_id IN ({placeholders})
                    """,
                    (error, *part),
                )

    def replay(
        self,
        event_id: str,
        *,
        executor_id_override: str | None = None,
        force: bool = False,
        replay_of_run_id: str | None = None,
    ) -> Event:
        with self._db.transaction() as conn:
            row = conn.execute(
                f"SELECT {_EVENT_COLUMNS} FROM event_inbox WHERE event_id = ?", (event_id,)
            ).fetchone()
            if row is None:
                raise ValueError(f"Event not found: {event_id}")
            event = self._row_to_event(row)
            check_replayable(event, force)
            payload = replay_payload(event.payload, executor_id_override, replay_of_run_id)
            # Only the row's own status changes; the inbox lease is untouched, so a Run in progress keeps it and the
            # replayed event waits its turn like any new pending event.
            conn.execute(
                """
                UPDATE event_inbox
                SET status = 'pending', attempts = 0, last_error = NULL, payload_json = ?
                WHERE event_id = ? AND status = ?
                """,
                (json.dumps(payload, ensure_ascii=False), event_id, event.status),
            )
        return replace(event, payload=payload, status="pending")


def check_replayable(event: Event, force: bool) -> None:
    if event.status == "failed" or (force and event.status == "done"):
        return
    if event.status == "processing":
        raise ValueError(f"Event {event.event_id} is processing; a replay never takes a Run in progress")
    if event.status == "dropped":
        raise ValueError(f"Event {event.event_id} is a dropped duplicate and cannot be replayed")
    hint = " (force=True also replays a done event)" if event.status == "done" else ""
    raise ValueError(f"Event {event.event_id} is {event.status}; only failed events are replayed{hint}")


def replay_payload(
    payload: dict[str, Any], executor_id_override: str | None, replay_of_run_id: str | None
) -> dict[str, Any]:
    updated = dict(payload)
    if executor_id_override:
        updated["executor_id"] = executor_id_override
        updated.pop("agent_id", None)
    if replay_of_run_id:
        updated["_replay_of_run_id"] = replay_of_run_id
    else:
        updated.pop("_replay_of_run_id", None)
    # Tells the replayed Run's forwards apart from the ones its first Run queued.
    updated["_replay_id"] = new_id("rpl")
    return updated


class SQLiteTimerAdapter:
    def __init__(self, db: SQLiteDatabase) -> None:
        self._db = db

    def reconcile(self, declarations: Sequence[ConfiguredTimer], *, now: datetime | None = None) -> None:
        desired = {timer.timer_id: timer for timer in declarations if timer.enabled}
        moment = now or datetime.now(UTC)
        with self._db.transaction() as conn:
            existing = {str(row[0]): (row[1], str(row[2])) for row in conn.execute(
                "SELECT timer_id, recurrence_seconds, due_at FROM timers WHERE timer_id GLOB ?",
                (CONFIG_TIMER_PREFIX + "*",),
            )}
            conn.executemany("DELETE FROM timers WHERE timer_id = ?", ((key,) for key in existing.keys() - desired.keys()))
            for key, timer in desired.items():
                due = to_utc_iso(timer.first_due(moment))
                if key in existing:
                    recurrence, persisted = existing[key]
                    if recurrence == timer.interval_seconds and timer.keeps(datetime.fromisoformat(persisted)):
                        due = persisted
                conn.execute(
                    """INSERT INTO timers (timer_id, inbox_id, kind, due_at, payload_json, recurrence_seconds, status)
                       VALUES (?, ?, 'schedule', ?, ?, ?, 'pending')
                       ON CONFLICT(timer_id) DO UPDATE SET
                           inbox_id = excluded.inbox_id, payload_json = excluded.payload_json,
                           recurrence_seconds = excluded.recurrence_seconds, due_at = excluded.due_at""",
                    (key, timer.inbox_id, due, json.dumps(timer.payload, ensure_ascii=False), timer.interval_seconds),
                )

    def schedule(
        self,
        kind: TimerKind,
        due_at: str,
        payload: dict[str, Any],
        recurrence_seconds: int | None = None,
        *,
        inbox_id: str = "default",
        session_id: str | None = None,
    ) -> str:
        timer_id = new_id("tmr")
        with self._db.transaction() as conn:
            conn.execute(
                """
                INSERT INTO timers (
                    timer_id, inbox_id, kind, due_at,
                    payload_json, recurrence_seconds, session_id, status
                ) VALUES (?, ?, ?, ?, ?, ?, ?, 'pending')
                """,
                (
                    timer_id,
                    inbox_id,
                    kind,
                    due_at,
                    json.dumps(payload, ensure_ascii=False),
                    recurrence_seconds,
                    session_id,
                ),
            )
        return timer_id

    def fire_configured(self, timer: TimerSpec, event: Event, next_due_at: str) -> bool:
        with self._db.transaction() as conn:
            claimed = conn.execute(
                "UPDATE timers SET due_at = ? WHERE timer_id = ? AND due_at = ? AND status = 'pending'",
                (next_due_at, timer.timer_id, timer.due_at),
            )
            if not claimed.rowcount or conn.execute(
                "SELECT 1 FROM event_inbox WHERE correlation_key = ? AND source = ? "
                "AND status IN ('pending', 'processing') LIMIT 1",
                (event.correlation_key, event.source),
            ).fetchone():
                return False
            _, duplicate = SQLiteInboxAdapter(self._db).append(event)
            return not duplicate

    def fetch_due(self, now_iso: str) -> list[TimerSpec]:
        rows = self._db.fetchall(
            """
            SELECT timer_id, inbox_id, kind, due_at,
                   payload_json, recurrence_seconds, session_id, status
            FROM timers
            WHERE status = 'pending' AND due_at <= ?
            ORDER BY due_at ASC
            """,
            (now_iso,),
        )
        return [
            TimerSpec(
                timer_id=str(row["timer_id"]),
                inbox_id=str(row["inbox_id"]),
                kind=cast(TimerKind, str(row["kind"])),
                due_at=str(row["due_at"]),
                payload=json.loads(str(row["payload_json"])),
                recurrence_seconds=row["recurrence_seconds"],
                session_id=row["session_id"],
                status=cast(TimerStatus, str(row["status"])),
            )
            for row in rows
        ]

    def mark_triggered(self, timer_id: str, next_due_at: str | None = None) -> None:
        with self._db.transaction() as conn:
            row = conn.execute(
                "SELECT kind FROM timers WHERE timer_id = ?",
                (timer_id,),
            ).fetchone()
            if row is None:
                raise KeyError(f"Timer not found: {timer_id}")
            kind = str(row["kind"])
            if kind == "schedule" and next_due_at is not None:
                conn.execute(
                    "UPDATE timers SET due_at = ?, status = 'pending' WHERE timer_id = ?",
                    (next_due_at, timer_id),
                )
            else:
                conn.execute(
                    "UPDATE timers SET status = 'done' WHERE timer_id = ?",
                    (timer_id,),
                )


class SQLiteOutboxAdapter:
    def __init__(self, db: SQLiteDatabase) -> None:
        self._db = db

    def enqueue(
        self,
        inbox_id: str,
        content: str,
        metadata: dict[str, Any] | None = None,
        *,
        not_before: str | None = None,
    ) -> OutboxMessage:
        msg = OutboxMessage(
            message_id=new_id("msg"),
            inbox_id=inbox_id,
            created_at=utc_now_iso(),
            content=content,
            status="pending",
            attempts=0,
            metadata=dict(metadata or {}),
            next_retry_at=not_before,
        )
        with self._db.transaction() as conn:
            conn.execute(
                """
                INSERT INTO outbox (
                    message_id, inbox_id, created_at, content,
                    status, attempts, metadata_json, next_retry_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    msg.message_id,
                    msg.inbox_id,
                    msg.created_at,
                    msg.content,
                    msg.status,
                    msg.attempts,
                    json.dumps(msg.metadata, ensure_ascii=False),
                    msg.next_retry_at,
                ),
            )
        return msg

    def receive_reviewer_notice(
        self, receipt: str, inbox_id: str, context: dict[str, Any], frame: dict[str, Any]
    ) -> None:
        message_id = f"node_notice/{receipt}"
        metadata = {key: context[key] for key in ("reply_channel", "reply_target", "correlation_key") if context.get(key)}
        raw_task = frame.get("task_context")
        task: dict[str, Any] = cast(dict[str, Any], raw_task) if isinstance(raw_task, dict) else {}
        metadata.update(
            kind="reviewer_switch", outcome_kind="emit", session_id=context.get("session_id") or frame.get("session_id"),
            task_context={"executor_id": context["executor_id"], "title": str(task.get("title", ""))},
        )
        with self._db.transaction() as conn:
            conn.execute("INSERT INTO outbox(message_id, inbox_id, created_at, content, status, attempts, metadata_json) "
                         "VALUES (?, ?, ?, ?, 'pending', 0, ?) ON CONFLICT(message_id) DO NOTHING",
                         (message_id, inbox_id, utc_now_iso(), str(frame["text"]), json.dumps(metadata, ensure_ascii=False)))

    def fetch_pending(self, limit: int = 20, *, now_iso: str | None = None) -> list[OutboxMessage]:
        rows = self._db.fetchall(
            """
            SELECT message_id, inbox_id, created_at, content, status, attempts, metadata_json, next_retry_at
            FROM outbox
            WHERE status = 'pending' AND (next_retry_at IS NULL OR next_retry_at <= ?)
            ORDER BY seq ASC
            LIMIT ?
            """,
            (now_iso or to_utc_iso(datetime.now(UTC)), limit),
        )
        return [
            OutboxMessage(
                message_id=str(row["message_id"]),
                inbox_id=str(row["inbox_id"]),
                created_at=str(row["created_at"]),
                content=str(row["content"]),
                status=cast(OutboxStatus, str(row["status"])),
                attempts=int(row["attempts"]),
                metadata=json.loads(str(row["metadata_json"])),
                next_retry_at=None if row["next_retry_at"] is None else str(row["next_retry_at"]),
            )
            for row in rows
        ]

    def approval_card(self, request_id: str) -> tuple[str, bool] | None:
        # The latest approval card for this request, and whether it is done travelling: sent, or given up on. A card
        # held for the digest or still retrying is pending.
        row = self._db.fetchone(
            "SELECT content, status FROM outbox WHERE json_extract(metadata_json, '$.kind') = 'approval_request' "
            "AND coalesce(json_extract(metadata_json, '$.approval_request_id'), json_extract(metadata_json, '$.request_id')) "
            "= ? ORDER BY seq DESC LIMIT 1",
            (request_id,),
        )
        return None if row is None else (str(row["content"]), row["status"] != "pending")

    def withdraw_approval(self, request_id: str) -> None:
        # Only unsent cards for the exact request. Sent cards and the resolution event retain the audit trail.
        with self._db.transaction() as conn:
            conn.execute("DELETE FROM outbox WHERE status = 'pending' AND json_extract(metadata_json, '$.kind') = "
                         "'approval_request' AND coalesce(json_extract(metadata_json, '$.approval_request_id'), "
                         "json_extract(metadata_json, '$.request_id')) = ?", (request_id,))

    def mark_sent(self, message_id: str) -> None:
        with self._db.transaction() as conn:
            conn.execute(
                "UPDATE outbox SET status = 'sent', next_retry_at = NULL WHERE message_id = ?",
                (message_id,),
            )

    def schedule_retry(self, message_id: str, error: str, next_retry_at: str) -> None:
        with self._db.transaction() as conn:
            conn.execute(
                """
                UPDATE outbox SET attempts = attempts + 1, last_error = ?, next_retry_at = ?
                WHERE message_id = ? AND status = 'pending'
                """,
                (error, next_retry_at, message_id),
            )

    def mark_failed(self, message_id: str, error: str) -> None:
        with self._db.transaction() as conn:
            conn.execute(
                """
                UPDATE outbox SET status = 'failed', attempts = attempts + 1, last_error = ?, next_retry_at = NULL
                WHERE message_id = ? AND status = 'pending'
                """,
                (error, message_id),
            )


class SQLiteLeaseLockAdapter:
    # Lease key is inbox_id; expired leases allow automatic crash takeover.
    def __init__(
        self,
        db: SQLiteDatabase,
        clock: Callable[[], float] = time.time,
    ) -> None:
        self._db = db
        self._clock = clock

    def acquire(self, inbox_id: str, worker_id: str, ttl_seconds: float) -> bool:
        with self._db.transaction() as conn:
            now = float(self._clock())
            expires_at = now + ttl_seconds
            row = conn.execute(
                "SELECT worker_id, expires_at FROM worker_leases WHERE inbox_id = ?",
                (inbox_id,),
            ).fetchone()
            if row is None:
                conn.execute(
                    "INSERT INTO worker_leases (inbox_id, worker_id, expires_at) VALUES (?, ?, ?)",
                    (inbox_id, worker_id, expires_at),
                )
                return True
            if str(row["worker_id"]) == worker_id or float(row["expires_at"]) <= now:
                conn.execute(
                    "UPDATE worker_leases SET worker_id = ?, expires_at = ? WHERE inbox_id = ?",
                    (worker_id, expires_at, inbox_id),
                )
                return True
        return False

    def renew(self, inbox_id: str, worker_id: str, ttl_seconds: float) -> bool:
        with self._db.transaction() as conn:
            now = float(self._clock())
            expires_at = now + ttl_seconds
            cur = conn.execute(
                """
                UPDATE worker_leases
                SET expires_at = ?
                WHERE inbox_id = ? AND worker_id = ? AND expires_at > ?
                """,
                (expires_at, inbox_id, worker_id, now),
            )
            return cur.rowcount > 0

    def release(self, inbox_id: str, worker_id: str) -> None:
        with self._db.transaction() as conn:
            conn.execute(
                "DELETE FROM worker_leases WHERE inbox_id = ? AND worker_id = ?",
                (inbox_id, worker_id),
            )


class SQLiteSessionStoreAdapter:
    def __init__(self, db: SQLiteDatabase, on_closed: Callable[[str], None] | None = None) -> None:
        self._db = db
        # Told, after the fact, of each session that can not go on any more: closed or archived.
        self.on_closed = on_closed

    def _closed(self, *session_ids: str) -> None:
        if self.on_closed is not None:
            for session_id in session_ids:
                self.on_closed(session_id)

    def _row_to_session(self, row: Any) -> SessionRef:
        return SessionRef(
            session_id=str(row["session_id"]),
            inbox_id=str(row["inbox_id"]),
            correlation_key=row["correlation_key"],
            executor_id=row["executor_id"],
            executor_session_id=row["executor_session_id"],
            status=cast(SessionStatus, str(row["status"])),
            work_key=row["work_key"],
            checkpoint=row["checkpoint"],
            pending_request_id=row["pending_request_id"],
            updated_at=str(row["updated_at"]),
            parent_session_id=row["parent_session_id"],
            task_link=task_link_from_json(row["task_link"]),
            forward=forward_from_json(row["forward"], str(row["inbox_id"])),
        )

    def get(self, session_id: str) -> SessionRef | None:
        row = self._db.fetchone(
            """
            SELECT session_id, inbox_id, correlation_key, executor_id, executor_session_id,
                   status, work_key, checkpoint, pending_request_id, updated_at, parent_session_id,
                   task_link, forward
            FROM sessions
            WHERE session_id = ?
            """,
            (session_id,),
        )
        return self._row_to_session(row) if row is not None else None

    def find_by_request_id(self, request_id: str) -> SessionRef | None:
        row = self._db.fetchone(
            """
            SELECT session_id, inbox_id, correlation_key, executor_id, executor_session_id,
                   status, work_key, checkpoint, pending_request_id, updated_at, parent_session_id,
                   task_link, forward
            FROM sessions
            WHERE pending_request_id = ?
            LIMIT 1
            """,
            (request_id,),
        )
        return self._row_to_session(row) if row is not None else None

    def find_by_correlation_key(self, inbox_id: str, correlation_key: str) -> SessionRef | None:
        row = self._db.fetchone(
            """
            SELECT session_id, inbox_id, correlation_key, executor_id, executor_session_id,
                   status, work_key, checkpoint, pending_request_id, updated_at, parent_session_id,
                   task_link, forward
            FROM sessions
            WHERE inbox_id = ? AND correlation_key = ? AND status IN ('active', 'suspended')
            ORDER BY updated_at DESC
            LIMIT 1
            """,
            (inbox_id, correlation_key),
        )
        return self._row_to_session(row) if row is not None else None

    def count_active_by_work_key(self, work_key: str, inbox_id: str | None = None) -> int:
        row = self._db.fetchone(
            """
            SELECT COUNT(*) AS cnt
            FROM sessions
            WHERE work_key = ? AND status IN ('active', 'suspended') AND (? IS NULL OR inbox_id = ?)
            """,
            (work_key, inbox_id, inbox_id),
        )
        return int(row["cnt"]) if row is not None else 0

    def list_active_by_work_key(self, work_key: str, inbox_id: str | None = None) -> list[str]:
        rows = self._db.fetchall(
            """
            SELECT session_id
            FROM sessions
            WHERE work_key = ? AND status IN ('active', 'suspended') AND (? IS NULL OR inbox_id = ?)
            ORDER BY updated_at DESC
            """,
            (work_key, inbox_id, inbox_id),
        )
        return [str(row["session_id"]) for row in rows]

    def archive_session(self, session_id: str) -> None:
        with self._db.transaction() as conn:
            conn.execute(
                """
                UPDATE sessions
                SET status = 'archived',
                    correlation_key = NULL,
                    pending_request_id = NULL,
                    updated_at = ?
                WHERE session_id = ?
                """,
                (utc_now_iso(), session_id),
            )
        self._closed(session_id)

    def close_session(self, session_id: str) -> None:
        with self._db.transaction() as conn:
            conn.execute(
                """
                UPDATE sessions
                SET status = 'closed',
                    correlation_key = NULL,
                    pending_request_id = NULL,
                    checkpoint = NULL,
                    updated_at = ?
                WHERE session_id = ?
                """,
                (utc_now_iso(), session_id),
            )
        self._closed(session_id)

    def list_sessions(
        self,
        *,
        inbox_id: str | None = None,
        status: str | None = None,
        parent_session_id: str | None = None,
    ) -> list[SessionRef]:
        clauses: list[str] = []
        params: list[Any] = []
        if inbox_id:
            clauses.append("inbox_id = ?")
            params.append(inbox_id)
        if status:
            clauses.append("status = ?")
            params.append(status)
        if parent_session_id:
            clauses.append("parent_session_id = ?")
            params.append(parent_session_id)
        where = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        rows = self._db.fetchall(
            f"""
            SELECT session_id, inbox_id, correlation_key, executor_id, executor_session_id,
                   status, work_key, checkpoint, pending_request_id, updated_at, parent_session_id,
                   task_link, forward
            FROM sessions
            {where}
            ORDER BY updated_at DESC
            """,
            tuple(params),
        )
        return [self._row_to_session(row) for row in rows]

    def save(self, session: SessionRef) -> None:
        ended = [session.session_id] if session.status in ("archived", "closed") else []
        with self._db.transaction() as conn:
            if session.correlation_key is not None and session.status in ("active", "suspended"):
                # Rebind correlation_key exclusively to the latest active session_id (rotation archives old).
                ended += [str(row["session_id"]) for row in conn.execute(
                    "SELECT session_id FROM sessions WHERE inbox_id = ? AND correlation_key = ? "
                    "AND session_id != ? AND status IN ('active', 'suspended')",
                    (session.inbox_id, session.correlation_key, session.session_id),
                )]
                conn.execute(
                    """
                    UPDATE sessions
                    SET status = 'archived',
                        correlation_key = NULL,
                        pending_request_id = NULL,
                        updated_at = ?
                    WHERE inbox_id = ? AND correlation_key = ?
                      AND session_id != ? AND status IN ('active', 'suspended')
                    """,
                    (utc_now_iso(), session.inbox_id, session.correlation_key, session.session_id),
                )
            conn.execute(
                """
                INSERT INTO sessions (
                    session_id, inbox_id, correlation_key, executor_id, executor_session_id,
                    status, work_key, checkpoint, pending_request_id, updated_at, parent_session_id, task_link,
                    forward
                )
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(session_id) DO UPDATE SET
                    inbox_id = excluded.inbox_id,
                    correlation_key = excluded.correlation_key,
                    executor_id = excluded.executor_id,
                    executor_session_id = excluded.executor_session_id,
                    status = excluded.status,
                    work_key = excluded.work_key,
                    checkpoint = excluded.checkpoint,
                    pending_request_id = excluded.pending_request_id,
                    updated_at = excluded.updated_at,
                    parent_session_id = excluded.parent_session_id,
                    task_link = excluded.task_link,
                    forward = excluded.forward
                """,
                (
                    session.session_id,
                    session.inbox_id,
                    session.correlation_key,
                    session.executor_id,
                    session.executor_session_id,
                    session.status,
                    session.work_key,
                    session.checkpoint,
                    session.pending_request_id,
                    session.updated_at,
                    session.parent_session_id,
                    task_link_to_json(session.task_link),
                    forward_to_json(session.forward),
                ),
            )
        self._closed(*ended)
