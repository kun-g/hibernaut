import sqlite3
from contextlib import closing

from collaboration.suggestions import SuggestionStore


def test_a_store_from_before_sections_keeps_its_lines_as_handled(tmp_path):
    path = tmp_path / "suggestions.db"
    with closing(sqlite3.connect(path)) as db, db:
        db.execute("CREATE TABLE handled (id INTEGER PRIMARY KEY AUTOINCREMENT, line TEXT NOT NULL, at REAL NOT NULL)")
        db.execute("INSERT INTO handled (line, at) VALUES ('hb-task-1：重复执行', 1e12)")

    store = SuggestionStore(path, clock=lambda: 1e12)
    store.log_handled(["评审跟进：PR #3 → 投到 proj:x"], section="dispatched")

    upto, sections = store.handled_lines()
    assert sections == {"handled": ["hb-task-1：重复执行"], "dispatched": ["评审跟进：PR #3 → 投到 proj:x"]}
    store.mark_reported("2026-12-04", upto)
    assert store.handled_lines() == (0, {})
