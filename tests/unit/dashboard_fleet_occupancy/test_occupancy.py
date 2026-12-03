import json
import sqlite3
import time
from contextlib import closing
from datetime import UTC, datetime

from dashboard import fleet_probe


def test_slots_exclude_previous_process_crash_and_finished_receipts(tmp_path, monkeypatch):
    path = tmp_path / "node.toml"
    path.write_text('[runner]\nrunner_id="new-node"\nmax_concurrent=4\nstate_dir="."\n'
                    '[relay]\nurl="wss://example.test:8790/ws"\n')
    birth = "Tue Dec  1 10:00:00 2026"
    timestamp = time.mktime(time.strptime(birth, "%a %b %d %H:%M:%S %Y"))
    def output(argv, **kwargs):
        if "lstart=" in argv:
            return birth
        return f"80 python -m agent_runtime.app.autonomous_node --config {path}"
    monkeypatch.setattr(fleet_probe.subprocess, "check_output", output)
    monkeypatch.setattr(fleet_probe, "_node_pid", lambda path, state: 80)
    monkeypatch.setattr(fleet_probe, "_names", lambda *args: ["client:33->hub:8790"])
    with closing(sqlite3.connect(tmp_path / "autonomous_workspaces.db")) as db:
        db.execute("CREATE TABLE autonomous_receipts(result)")
        for offset, uncertain in [(-3600, True), (60, True), (61, False)]:
            result = {"started_at": datetime.fromtimestamp(timestamp + offset, UTC).isoformat(),
                      "error_summary": "node stopped before recording completion; inspect workspace before retrying"
                                       if uncertain else ""}
            db.execute("INSERT INTO autonomous_receipts VALUES (?)", (json.dumps(result),))
        db.commit()
    snap = fleet_probe.node(path)
    assert (snap["id"], snap["used"], snap["capacity"]) == ("new-node", 1, 4)
