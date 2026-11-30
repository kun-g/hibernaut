import tomllib
from datetime import UTC, datetime, timedelta

import pytest

from agent_runtime.adapters.storage_sqlite.db import SQLiteDatabase
from agent_runtime.adapters.storage_sqlite.ops_status import SQLiteOpsStatus
from agent_runtime.adapters.storage_sqlite.stores import SQLiteInboxAdapter, SQLiteTimerAdapter
from agent_runtime.app.config import parse_config
from agent_runtime.core.models import ConfiguredTimer
from agent_runtime.engine.scheduler import TimerScheduler

WEEK = 7 * 86400
PROJECT = {"repo": "fixture/p", "checkout": "/tmp/p", "inbox_id": "proj:p"}
# Monday 09:40 in UTC+8.
MONDAY = datetime(2026, 12, 7, 1, 40, tzinfo=UTC)


def _timers(raw_timer):
    return parse_config({"projects": {"p": PROJECT}, "timers": [raw_timer]}).timers


def test_toml_offset_datetime_and_iso_string_are_accepted():
    doc = tomllib.loads('[[timers]]\nname = "steam"\ninbox_id = "proj:p"\ninterval_seconds = 604800\n'
                        "start_at = 2026-12-07T09:40:00+08:00\n")
    (from_toml,) = parse_config({"projects": {"p": PROJECT}, **doc}).timers
    (from_string,) = _timers({"name": "steam", "inbox_id": "proj:p", "interval_seconds": WEEK,
                              "start_at": "2026-12-07T09:40:00+08:00"})
    assert from_toml.start_at == from_string.start_at == "2026-12-07T01:40:00.000000+00:00"
    (plain,) = _timers({"name": "steam", "inbox_id": "proj:p", "interval_seconds": WEEK})
    assert plain.start_at is None


@pytest.mark.parametrize("start_at", ["2026-12-07T09:40:00", datetime(2026, 12, 7, 9, 40), "next monday", 7])
def test_start_at_without_offset_or_not_a_time_is_refused(start_at):
    with pytest.raises(ValueError, match=r"timers\[0\]\.start_at"):
        _timers({"name": "steam", "inbox_id": "proj:p", "interval_seconds": WEEK, "start_at": start_at})


def _store():
    db = SQLiteDatabase()
    return db, SQLiteTimerAdapter(db)


def _due(db):
    return datetime.fromisoformat(str(db.fetchone("SELECT due_at FROM timers WHERE timer_id = 'config:steam'")[0]))


def _steam(start_at=MONDAY, interval=WEEK):
    return ConfiguredTimer("steam", "proj:p", interval, {}, True, start_at.isoformat() if start_at else None)


def test_future_start_is_the_first_due_time():
    db, timers = _store()
    timers.reconcile([_steam()], now=MONDAY - timedelta(days=3))
    assert _due(db) == MONDAY


def test_past_start_gives_the_next_time_on_its_grid():
    db, timers = _store()
    timers.reconcile([_steam()], now=MONDAY + timedelta(weeks=2, minutes=20))
    assert _due(db) == MONDAY + timedelta(weeks=3)


def test_reload_keeps_an_aligned_due_time_and_realigns_one_off_the_grid():
    db, timers = _store()
    timers.reconcile([_steam(start_at=None)], now=MONDAY + timedelta(minutes=37))
    assert _due(db) == MONDAY + timedelta(weeks=1, minutes=37)
    # Adding start_at to a running timer moves it onto the grid.
    timers.reconcile([_steam()], now=MONDAY + timedelta(hours=1))
    assert _due(db) == MONDAY + timedelta(weeks=1)
    # A later reload or restart keeps the persisted time, even one already missed.
    timers.reconcile([_steam()], now=MONDAY + timedelta(weeks=1, hours=5))
    assert _due(db) == MONDAY + timedelta(weeks=1)
    timers.reconcile([_steam(start_at=MONDAY + timedelta(minutes=20))], now=MONDAY + timedelta(weeks=1, hours=5))
    assert _due(db) == MONDAY + timedelta(weeks=2, minutes=20)


def test_a_missed_week_fires_once_and_stays_on_the_grid():
    db, timers = _store()
    timers.reconcile([_steam()], now=MONDAY - timedelta(days=1))
    scheduler = TimerScheduler(timers=timers, inbox=SQLiteInboxAdapter(db))
    assert scheduler.tick((MONDAY + timedelta(weeks=1, hours=2)).isoformat()) == 1
    assert _due(db) == MONDAY + timedelta(weeks=2)


def test_runtime_status_shows_the_start_and_the_next_due_time():
    db, timers = _store()
    timers.reconcile([_steam()], now=MONDAY - timedelta(days=1))
    status = SQLiteOpsStatus(db, timers=lambda: [_steam()], sde_agents=frozenset, delivers=lambda _: False)
    (row,) = status.report(hours=24, timer_runs=3)["timers"]
    assert (row["start_at"], datetime.fromisoformat(row["next_due"])) == (MONDAY.isoformat(), MONDAY)
