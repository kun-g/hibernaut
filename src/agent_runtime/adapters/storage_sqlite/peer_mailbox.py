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
                "INSERT OR REPLACE INTO peer_stopped "
                "(receiver, task_id, attempt_id, inbox_id, reason, stopped_at, swept) VALUES (?, ?, ?, ?, ?, ?, 0)",
                (self.receiver, task_id, attempt_id, inbox_id, reason, now.isoformat()),
            )
            cutoff = (now - _STOPPED_KEEP).isoformat()
            conn.execute("DELETE FROM peer_stopped WHERE receiver = ? AND stopped_at < ?", (self.receiver, cutoff))
            conn.execute("DELETE FROM peer_handled WHERE receiver = ? AND handled_at < ?", (self.receiver, cutoff))

    def mark_handled(self, msg_id: str, how: str) -> None:
        # how: 'accepted' (a turn's result) or 'rejected' (answered with a resend); either way it is no stray.
        with self._db.transaction() as conn:
            conn.execute("INSERT OR IGNORE INTO peer_handled (msg_id, receiver, how, handled_at) VALUES (?, ?, ?, ?)",
                         (msg_id, self.receiver, how, utc_now_iso()))

    def take_strays(self, ids_of: Callable[[str], tuple[str, str] | None]) -> list[StrayResult]:
        # Messages that name a stopped attempt (ids_of reads task_id and attempt_id from a body) and that no turn
        # accepted or answered, oldest first. Open ones are checked every time; the first sweep after a stop also checks
        # those already consumed, since a turn's take() marks its whole batch and accepts only one. Each is returned once,
        # marked consumed and recorded as a stray, so no later turn mistakes it for its own result.
        with self._db.transaction() as conn:
            stopped = {
                (str(r["task_id"]), str(r["attempt_id"])): r
                for r in conn.execute("SELECT task_id, attempt_id, inbox_id, reason, stopped_at, swept FROM peer_stopped "
                                      "WHERE receiver = ?", (self.receiver,)).fetchall()
            }
            if not stopped:
                return []
            unhandled = ("SELECT msg_id, kind, from_addr, body, record_json, ts, rowid FROM peer_messages m "
                         "WHERE receiver = ? AND kind = 'user' "
                         "AND NOT EXISTS (SELECT 1 FROM peer_handled h WHERE h.msg_id = m.msg_id)")
            rows = {r["msg_id"]: r for r in conn.execute(f"{unhandled} AND consumed_at IS NULL", (self.receiver,))}
            for (task_id, attempt_id), row in stopped.items():
                if row["swept"]:
                    continue
                # instr() narrows the scan to bodies naming the attempt; ids_of decides below.
                for r in conn.execute(f"{unhandled} AND consumed_at IS NOT NULL AND instr(body, ?) > 0",
                                      (self.receiver, attempt_id)):
                    rows[r["msg_id"]] = r
                conn.execute("UPDATE peer_stopped SET swept = 1 WHERE receiver = ? AND task_id = ? AND attempt_id = ?",
                             (self.receiver, task_id, attempt_id))
            found: list[StrayResult] = []
            now = utc_now_iso()
            for r in sorted(rows.values(), key=lambda r: (float(r["ts"]), int(r["rowid"]))):
                ids = ids_of(str(r["body"]))
                hit = stopped.get(ids) if ids is not None else None
                if ids is None or hit is None:
                    continue
                conn.execute("UPDATE peer_messages SET consumed_at = COALESCE(consumed_at, ?) WHERE msg_id = ?",
                             (now, r["msg_id"]))
                conn.execute("INSERT OR IGNORE INTO peer_handled (msg_id, receiver, how, handled_at) "
                             "VALUES (?, ?, 'stray', ?)", (r["msg_id"], self.receiver, now))
                record = PeerRecord(msg_id=str(r["msg_id"]), kind=str(r["kind"]), from_addr=r["from_addr"],
                                    body=str(r["body"]), ts=float(r["ts"]),
                                    record=cast(dict[str, Any], json.loads(r["record_json"])))
                found.append(StrayResult(record=record, task_id=ids[0], attempt_id=ids[1], inbox_id=hit["inbox_id"],
                                         reason=str(hit["reason"]), stopped_at=str(hit["stopped_at"])))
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
