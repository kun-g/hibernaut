from __future__ import annotations

import sqlite3
import time
import unicodedata
from collections.abc import Callable, Sequence
from contextlib import closing
from datetime import timedelta
from pathlib import Path
from uuid import uuid4


class SuggestionStore:
    def __init__(self, path: Path, *, clock: Callable[[], float] = time.time) -> None:
        self._path = path
        self._clock = clock
        with closing(sqlite3.connect(path)) as db:
            db.execute("""CREATE TABLE IF NOT EXISTS suggestions (
                title_key TEXT PRIMARY KEY, id TEXT NOT NULL UNIQUE, title TEXT NOT NULL, detail TEXT NOT NULL,
                visible_until REAL NOT NULL, dismissed_until REAL)""")
            # What the look-around did since its last report, and the days a report was taken for. section says
            # which part of the report a line goes in: what it settled ("handled") or sent out ("dispatched").
            db.execute("CREATE TABLE IF NOT EXISTS handled (id INTEGER PRIMARY KEY AUTOINCREMENT, line TEXT NOT NULL, "
                       "at REAL NOT NULL, section TEXT NOT NULL DEFAULT 'handled')")
            if "section" not in {str(row[1]) for row in db.execute("PRAGMA table_info(handled)")}:
                db.execute("ALTER TABLE handled ADD COLUMN section TEXT NOT NULL DEFAULT 'handled'")
            db.execute("CREATE TABLE IF NOT EXISTS reports (day TEXT PRIMARY KEY, taken_at REAL NOT NULL)")
            if "rejection_upto" not in {str(row[1]) for row in db.execute("PRAGMA table_info(reports)")}:
                db.execute("ALTER TABLE reports ADD COLUMN rejection_upto INTEGER NOT NULL DEFAULT 0")
            db.commit()

    def log_handled(self, lines: Sequence[str], section: str = "handled") -> None:
        with closing(sqlite3.connect(self._path)) as db, db:
            now = self._clock()
            # Reports switched off must not let the log grow without end.
            db.execute("DELETE FROM handled WHERE at <= ?", (now - timedelta(days=14).total_seconds(),))
            db.executemany("INSERT INTO handled (line, at, section) VALUES (?, ?, ?)",
                           [(line, now, section) for line in lines])

    def reported(self, day: str) -> bool:
        with closing(sqlite3.connect(self._path)) as db:
            return db.execute("SELECT 1 FROM reports WHERE day = ?", (day,)).fetchone() is not None

    def handled_lines(self) -> tuple[int, dict[str, list[str]]]:
        # (the last row read, section -> its lines not yet in a delivered report); read only.
        with closing(sqlite3.connect(self._path)) as db:
            rows = db.execute("SELECT id, line, section FROM handled ORDER BY id").fetchall()
        sections: dict[str, list[str]] = {}
        for row in rows:
            sections.setdefault(str(row[2]), []).append(str(row[1]))
        return (int(rows[-1][0]) if rows else 0), sections

    def reported_rejection(self) -> int:
        with closing(sqlite3.connect(self._path)) as db:
            return int(db.execute("SELECT coalesce(max(rejection_upto), 0) FROM reports").fetchone()[0])

    def mark_reported(self, day: str, upto: int, rejection_upto: int = 0) -> None:
        # Only once the report is in the Outbox: until then the day stays open and its lines stay for a resend.
        # Lines logged after the report was read (above upto) wait for the next one.
        with closing(sqlite3.connect(self._path)) as db, db:
            db.execute("BEGIN IMMEDIATE")
            db.execute("INSERT INTO reports (day, taken_at, rejection_upto) VALUES (?, ?, ?) ON CONFLICT(day) DO NOTHING",
                       (day, self._clock(), rejection_upto))
            db.execute("DELETE FROM handled WHERE id <= ?", (upto,))

    def publish(self, suggestions: Sequence[tuple[str, str]]) -> None:
        if not suggestions:
            return
        with closing(sqlite3.connect(self._path)) as db, db:
            db.execute("BEGIN IMMEDIATE")
            now = self._clock()
            db.execute("DELETE FROM suggestions WHERE coalesce(dismissed_until, visible_until) <= ?", (now,))
            for title, detail in suggestions:
                key = " ".join(unicodedata.normalize("NFKC", title).casefold().split())
                db.execute("INSERT INTO suggestions VALUES (?, ?, ?, ?, ?, NULL) ON CONFLICT(title_key) DO NOTHING",
                           (key, uuid4().hex, title, detail, now + timedelta(days=3).total_seconds()))

    def active(self) -> list[dict[str, str]]:
        with closing(sqlite3.connect(self._path)) as db:
            db.row_factory = sqlite3.Row
            return [dict(row) for row in db.execute(
                "SELECT id, title, detail FROM suggestions WHERE dismissed_until IS NULL AND visible_until > ? "
                "ORDER BY visible_until DESC, rowid", (self._clock(),))]

    def dismiss(self, suggestion_id: str) -> dict[str, str]:
        with closing(sqlite3.connect(self._path)) as db, db:
            now = self._clock()
            changed = db.execute(
                "UPDATE suggestions SET dismissed_until = coalesce(dismissed_until, ?) WHERE id = ? "
                "AND coalesce(dismissed_until, visible_until) > ?",
                (now + timedelta(days=30).total_seconds(), suggestion_id, now),
            )
            if not changed.rowcount:
                raise KeyError("建议已过期或不存在")
        return {"id": suggestion_id}
