from __future__ import annotations

import json
from collections.abc import Callable, Collection, Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any, cast

from agent_runtime.adapters.storage_sqlite.db import SQLiteDatabase
from agent_runtime.core.models import utc_now_iso


@dataclass(frozen=True, slots=True)
class PeerRecord:
    msg_id: str
    kind: str
    from_addr: str | None
    body: str
    ts: float
    record: dict[str, Any]


@dataclass(frozen=True, slots=True)
class StrayResult:
    record: PeerRecord
    task_id: str
    attempt_id: str
    inbox_id: str | None
    reason: str
    stopped_at: str


# Stopped attempts older than this are forgotten; a session told to stop does not answer weeks later.
_STOPPED_KEEP = timedelta(days=30)


class SQLitePeerMailbox:
    # What Hibernaut has read from a ccpeer receiver's logs. The cursor and the records it covers commit in one
    # transaction, so a record is either read again after a restart or already stored here, never lost.
    def __init__(self, db: SQLiteDatabase, receiver: str) -> None:
        self._db = db
        self.receiver = receiver

    def cursor(self, log: str) -> int:
        row = self._db.fetchone("SELECT offset FROM peer_cursors WHERE receiver = ? AND log = ?", (self.receiver, log))
        return int(row["offset"]) if row is not None else 0

    def store(self, log: str, records: Sequence[Mapping[str, Any]], offset: int) -> int:
        # Returns how many records were new; a msg_id seen before is skipped.
        added = 0
        with self._db.transaction() as conn:
            for rec in records:
                msg_id = rec.get("msg_id")
                if not isinstance(msg_id, str) or not msg_id:
                    continue
                ts = rec.get("ts")
                body = rec.get("body")
                from_addr = rec.get("from_addr")
                cur = conn.execute(
                    "INSERT OR IGNORE INTO peer_messages "
                    "(msg_id, receiver, kind, from_addr, body, record_json, ts, consumed_at) "
                    "VALUES (?, ?, ?, ?, ?, ?, ?, NULL)",
                    (msg_id, self.receiver, str(rec.get("type") or log), from_addr if isinstance(from_addr, str) else None,
                     body if isinstance(body, str) else "", json.dumps(dict(rec), ensure_ascii=False),
                     float(ts) if isinstance(ts, (int, float)) else 0.0),
                )
                added += cur.rowcount
            conn.execute(
                "INSERT INTO peer_cursors (receiver, log, offset, updated_at) VALUES (?, ?, ?, ?) "
                "ON CONFLICT(receiver, log) DO UPDATE SET offset = excluded.offset, updated_at = excluded.updated_at",
                (self.receiver, log, offset, utc_now_iso()),
            )
        return added

    def take(self, kind: str, from_addrs: Collection[str], since: float) -> list[PeerRecord]:
        # Open records of a kind from these senders received at or after `since`, oldest first; each is returned once.
        if not from_addrs:
            return []
        marks = ", ".join("?" for _ in from_addrs)
        with self._db.transaction() as conn:
            rows = conn.execute(
                f"SELECT msg_id, kind, from_addr, body, record_json, ts FROM peer_messages "
                f"WHERE receiver = ? AND kind = ? AND consumed_at IS NULL AND ts >= ? AND from_addr IN ({marks}) "
                "ORDER BY ts, rowid",
                (self.receiver, kind, since, *from_addrs),
            ).fetchall()
            now = utc_now_iso()
            for row in rows:
                conn.execute("UPDATE peer_messages SET consumed_at = ? WHERE msg_id = ?", (now, row["msg_id"]))
        return [
            PeerRecord(msg_id=str(r["msg_id"]), kind=str(r["kind"]), from_addr=r["from_addr"], body=str(r["body"]),
                       ts=float(r["ts"]), record=cast(dict[str, Any], json.loads(r["record_json"])))
            for r in rows
        ]

    def mark_stopped(self, task_id: str, attempt_id: str, inbox_id: str | None, reason: str) -> None:
        now = datetime.now(UTC)
        with self._db.transaction() as conn:
            conn.execute(
                "INSERT OR REPLACE INTO peer_stopped (receiver, task_id, attempt_id, inbox_id, reason, stopped_at) "
                "VALUES (?, ?, ?, ?, ?, ?)",
                (self.receiver, task_id, attempt_id, inbox_id, reason, now.isoformat()),
            )
            # peer_handled is kept, like peer_messages: a forgotten 'accepted' would turn that result into a stray.
            conn.execute("DELETE FROM peer_stopped WHERE receiver = ? AND stopped_at < ?",
                         (self.receiver, (now - _STOPPED_KEEP).isoformat()))

    def mark_handled(self, msg_id: str, how: str) -> None:
        # how: 'accepted' (a turn's result) or 'rejected' (answered with a resend); either way it is no stray.
        with self._db.transaction() as conn:
            conn.execute("INSERT OR IGNORE INTO peer_handled (msg_id, receiver, how, handled_at) VALUES (?, ?, ?, ?)",
                         (msg_id, self.receiver, how, utc_now_iso()))

    def take_strays(self, ids_of: Callable[[str], tuple[str, str] | None]) -> list[StrayResult]:
        # User messages that name a stopped attempt (ids_of reads task_id and attempt_id from a body) and that no turn
        # accepted or answered, consumed or not (a turn's take() marks its whole batch and accepts only one), oldest
        # first. Each body is read once into peer_result_ids, so the match is a join that a later stop or a later
        # consumer cannot get ahead of. Each stray is returned once, marked consumed and recorded as handled. One
        # transaction: if anything fails, nothing of it counts and the next call starts over.
        with self._db.transaction() as conn:
            unread = conn.execute(
                "SELECT msg_id, body FROM peer_messages m WHERE receiver = ? AND kind = 'user' "
                "AND NOT EXISTS (SELECT 1 FROM peer_result_ids i WHERE i.msg_id = m.msg_id)", (self.receiver,),
            ).fetchall()
            for r in unread:
                ids = ids_of(str(r["body"]))
                conn.execute("INSERT OR IGNORE INTO peer_result_ids (msg_id, receiver, task_id, attempt_id) VALUES (?, ?, ?, ?)",
                             (r["msg_id"], self.receiver, *(ids if ids is not None else (None, None))))
            rows = conn.execute(
                "SELECT m.msg_id, m.kind, m.from_addr, m.body, m.record_json, m.ts, i.task_id, i.attempt_id, "
                "s.inbox_id, s.reason, s.stopped_at "
                "FROM peer_result_ids i "
                "JOIN peer_stopped s ON s.receiver = i.receiver AND s.task_id = i.task_id AND s.attempt_id = i.attempt_id "
                "JOIN peer_messages m ON m.msg_id = i.msg_id "
                "WHERE i.receiver = ? AND NOT EXISTS (SELECT 1 FROM peer_handled h WHERE h.msg_id = i.msg_id) "
                "ORDER BY m.ts, m.rowid",
                (self.receiver,),
            ).fetchall()
            found: list[StrayResult] = []
            now = utc_now_iso()
            for r in rows:
                conn.execute("UPDATE peer_messages SET consumed_at = COALESCE(consumed_at, ?) WHERE msg_id = ?",
                             (now, r["msg_id"]))
                conn.execute("INSERT OR IGNORE INTO peer_handled (msg_id, receiver, how, handled_at) VALUES (?, ?, 'stray', ?)",
                             (r["msg_id"], self.receiver, now))
                record = PeerRecord(msg_id=str(r["msg_id"]), kind=str(r["kind"]), from_addr=r["from_addr"],
                                    body=str(r["body"]), ts=float(r["ts"]),
                                    record=cast(dict[str, Any], json.loads(r["record_json"])))
                found.append(StrayResult(record=record, task_id=str(r["task_id"]), attempt_id=str(r["attempt_id"]),
                                         inbox_id=r["inbox_id"], reason=str(r["reason"]),
                                         stopped_at=str(r["stopped_at"])))
        return found

    def take_controls(self, orig_msg_ids: Collection[str], from_addrs: Collection[str], since: float) -> list[PeerRecord]:
        # Control receipts (`held` and the like) about messages Hibernaut sent, or from the conversation's session.
        rows = self._db.fetchall(
            "SELECT msg_id, kind, from_addr, body, record_json, ts FROM peer_messages "
            "WHERE receiver = ? AND kind = 'control' AND consumed_at IS NULL AND ts >= ? ORDER BY ts, rowid",
            (self.receiver, since),
        )
        picked: list[PeerRecord] = []
        for r in rows:
            record = cast(dict[str, Any], json.loads(r["record_json"]))
            if record.get("orig_msg_id") in orig_msg_ids or r["from_addr"] in from_addrs:
                picked.append(PeerRecord(msg_id=str(r["msg_id"]), kind="control", from_addr=r["from_addr"],
                                         body=str(r["body"]), ts=float(r["ts"]), record=record))
        if picked:
            with self._db.transaction() as conn:
                now = utc_now_iso()
                for rec in picked:
                    conn.execute("UPDATE peer_messages SET consumed_at = ? WHERE msg_id = ?", (now, rec.msg_id))
        return picked
