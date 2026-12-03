import json
import sys
from pathlib import Path

from tests.support.mixed_node import HUB, NODE, Trial, port, until
from tests.support.sde_executor import dev


def test_one_node_serves_project_executors(tmp_path):
    trial = Trial(tmp_path)
    relay, trial.http = port(), port()
    while relay == trial.http:
        trial.http = port()
    trial.write(trial.hb.replace("18780", str(relay)).replace('"review", "dev"]', '"review", "dev", "marker"]') + f"""
[channels]
port = {trial.http}

[executors.marker]
factory = "tests.support.node_probe_executor:MarkerExecutor"
workspace_lease = false
""", trial.node.replace("18780", str(relay)))

    # The controlled model CLI waits inside the SDE's real git worktree until the query finishes.
    hold = ("from pathlib import Path; import sys,time; root=Path(sys.argv[1]); (root/'entered').touch(); "
            "deadline=time.monotonic()+30\nwhile not (root/'release').exists() and time.monotonic()<deadline: time.sleep(.025)")
    change = dev(write={"feature.py": "ANSWER = 198\n"}, summary="implemented feature 198")
    change["run"] = [[sys.executable, "-c", hold, str(tmp_path)]]
    (tmp_path / "plan").write_text(json.dumps({"sde": [change], "reviewer": [
        {"verdict": "pass", "summary": "feature 198 reviewed", "blocking": []}
    ]}))

    with trial.running(HUB) as hub, trial.running(NODE) as node:
        until(trial.connected)
        assert hub.poll() is node.poll() is None
        event = trial.post("demo:main", "write", {"executor_id": "dev", "requirements": "implement feature 198"}, "task198")
        until((tmp_path / "entered").exists)
        log = tmp_path / f"{NODE}.log"
        assert "workspace_lease acquired" in log.read_text()
        assert "workspace_lease released" not in log.read_text()
        # Another write in this Inbox must remain pending until its worker releases the first Run.
        trial.post("demo:main", "second", {"executor_id": "dev", "requirements": "repeat verification"}, "task198")
        trial.post("demo:task-2", "read", {"executor_id": "query", "text": "find function definitions"}, "task198")
        until(lambda: "calc.py:1:def divide(a, b):" in trial.messages("demo:task-2"))
        assert not (tmp_path / "release").exists()
        assert "workspace_lease released" not in log.read_text()
        assert trial.rows("SELECT status FROM event_inbox WHERE external_id='second'") == [("pending",)]
        assert trial.rows("SELECT owner_scope,work_key FROM autonomous_worktrees", db="node-state/autonomous_workspaces.db") == [
            ("demo:main", "task198")]
        (tmp_path / "release").touch()
        until(lambda: "implemented feature 198" in trial.messages("demo:main"))
        until(lambda: trial.rows("SELECT status FROM event_inbox WHERE external_id='second'") == [("done",)])
        workdir, = trial.rows("SELECT workdir FROM workspaces WHERE work_key='task198'", db="node-state/node_runtime.db")[0]
        assert (Path(workdir) / "feature.py").read_text() == "ANSWER = 198\n"
        trial.post("demo:main", "review", {"executor_id": "review", "review_of": "task198", "base_ref": "main",
                   "requirements": "review feature 198"}, "independent-review")
        until(lambda: "feature 198 reviewed" in trial.messages("demo:main"))
        trial.post("demo:task-3", "custom", {"executor_id": "marker", "text": "request marker"}, "marker")
        [(sid, pending, checkpoint)] = until(lambda: trial.rows(
            "SELECT session_id,pending_request_id,checkpoint FROM sessions WHERE inbox_id=? AND status='suspended'",
            ("demo:task-3",)))
        checkpoint = json.loads(checkpoint)
        nonce = json.loads(checkpoint["inner_checkpoint"])["nonce"]
        assert checkpoint["runner_id"] == "local-node"
        assert json.loads(checkpoint["deferred_key"]) == ["probe.marker", {"nonce": nonce}]
        assert not (tmp_path / "approved-marker").exists()
        trial.post("demo:task-3", "approve", {"event_type": "approval.decided", "approval_request_id": pending,
                   "approved": True}, "marker")
        until(lambda: f"marker {nonce}" in trial.messages("demo:task-3"))
        assert (tmp_path / "approved-marker").read_text() == f"{node.pid} {nonce}"
        receipts = [json.loads(r[0]) for r in trial.rows("SELECT result FROM autonomous_receipts ORDER BY rowid",
                    db="node-state/autonomous_workspaces.db")]
        summary = [(r["run_id"], r["executor_id"], r["structured_output"]["autonomous_outcome"]["kind"]) for r in receipts]
        print(f"hub={hub.pid} node={node.pid} event={event} approval={sid}/{pending} nonce={nonce} receipts={summary}")
        assert sorted((name, kind) for _, name, kind in summary) == [
            ("dev", "emit"), ("dev", "emit"), ("marker", "emit"), ("marker", "suspend"), ("query", "emit"), ("review", "emit")]
        assert {r["runner_id"] for r in receipts} == {"local-node"}
        assert hub.poll() is node.poll() is None
