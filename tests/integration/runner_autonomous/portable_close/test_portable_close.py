from tests.support.autonomous_cleanup import KEY, CleanupTrial
from tests.support.mixed_node import NODE, until


def test_portable_completions_never_register_or_reclaim_existing_write(tmp_path):
    trial = CleanupTrial(tmp_path)
    with trial.live():
        tree, _ = trial.write_tree()
        original = (tree / "calc.py").read_bytes()
        for i, name in enumerate(("query", "empty", "portable")):
            inbox = f"demo:task-{i}"
            trial.done(trial.post(inbox, name, {"executor_id": name, "text": "portable"}, KEY))
            assert {"query": "def divide", "empty": "hb-cli-", "portable": "portable complete"}[name] in trial.messages(inbox)
            if name != "portable":
                assert trial.close_task(inbox)["status"] in ("closed", "closing")
            # Event completion precedes session close; a manual close can also queue behind the Run's lease.
            until(lambda: trial.rows("SELECT status FROM sessions WHERE inbox_id=?", (inbox,)) == [("closed",)])
            assert trial.rows("SELECT owner_scope,status,attempts FROM node_workspaces") == [("demo:task-7", "active", 0)]
            assert trial.affinity() == [(trial.runner,)]
            assert trial.rows("SELECT owner_scope FROM autonomous_worktrees", db=trial.registry) == [("demo:task-7",)]
            assert "workspace reclaim requested" not in (tmp_path / f"{NODE}.log").read_text()
            assert (tree / "calc.py").read_bytes() == original
