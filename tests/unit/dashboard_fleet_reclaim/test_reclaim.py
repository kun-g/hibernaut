import sqlite3
from contextlib import closing

from dashboard.fleet_probe import reclaim_summary


def test_autonomous_reclaim_results(tmp_path):
    path = tmp_path / "hub.db"
    with closing(sqlite3.connect(path)) as db:
        db.execute("CREATE TABLE node_workspaces(owner_scope, runner_id, routed_work_key, "
                   "status, result, kept_ref, updated_at)")
        assert reclaim_summary(path)["total"] == 0
        db.executemany("INSERT INTO node_workspaces VALUES ('p', 'remote', ?, ?, ?, ?, 'now')", [
            ("busy", "pending", "blocked (run_active): workspace is in use", ""),
            ("dirty", "reclaimed", "bundle imported", "refs/hb-abandoned/remote/dirty"),
            ("down", "pending", "blocked (runner_offline): disconnected", ""),
            ("import", "pending", "not kept here (fixture failure); still on remote", ""),
            ("bundle", "pending", "blocked (bundle_failed): leftovers not saved: fixture failure", ""),
            ("active", "active", "", ""),
            (None, "pending", "", ""),
        ])
        db.commit()
    snap = reclaim_summary(path)
    assert (snap["total"], snap["pending"], snap["blocked"], snap["preserved"]) == (6, 4, 1, 1)
    assert {r["retry"] for r in snap["rows"] if r["work_key"] in ("import", "bundle")} == {"hub_save_failed", "node_save_failed"}
    assert [r["status"] for r in snap["rows"][:2]] == ["pending", "pending"]
    assert next(r for r in snap["rows"] if r["work_key"] == "busy")["lease_blocked"]
