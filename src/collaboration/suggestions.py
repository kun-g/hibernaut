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
            # What the look-around did since its last report, and the days a report was taken for.
            db.execute("CREATE TABLE IF NOT EXISTS handled (id INTEGER PRIMARY KEY AUTOINCREMENT, line TEXT NOT NULL, "
                       "at REAL NOT NULL)")
            db.execute("CREATE TABLE IF NOT EXISTS reports (day TEXT PRIMARY KEY, taken_at REAL NOT NULL)")
            db.commit()

    def log_handled(self, lines: Sequence[str]) -> None:
        with closing(sqlite3.connect(self._path)) as db, db:
            now = self._clock()
            # Reports switched off must not let the log grow without end.
            db.execute("DELETE FROM handled WHERE at <= ?", (now - timedelta(days=14).total_seconds(),))
            db.executemany("INSERT INTO handled (line, at) VALUES (?, ?)", [(line, now) for line in lines])

    def take_report(self, day: str) -> list[str] | None:
        # The handled lines for the report of day, once: None when that day's report was already taken.
        with closing(sqlite3.connect(self._path)) as db, db:
            db.execute("BEGIN IMMEDIATE")
            claimed = db.execute("INSERT INTO reports VALUES (?, ?) ON CONFLICT(day) DO NOTHING", (day, self._clock()))
            if not claimed.rowcount:
                return None
            lines = [str(row[0]) for row in db.execute("SELECT line FROM handled ORDER BY id")]
            db.execute("DELETE FROM handled")
            return lines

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
