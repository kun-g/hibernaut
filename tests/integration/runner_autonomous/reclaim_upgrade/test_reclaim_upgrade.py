import sqlite3
from contextlib import closing

from tests.support.autonomous_cleanup import CleanupTrial
from tests.support.mixed_node import HUB, NODE, until


def test_legacy_worktree_reported_after_hub_closed_its_session(tmp_path):
    trial = CleanupTrial(tmp_path)
    with trial.live():
        tree, _ = trial.write_tree()
    # Recreate the pre-upgrade hub DB shape offline, preserving the real worktree, session and node registry.
    with closing(sqlite3.connect(tmp_path / "hibernaut.db")) as db, db:
        db.execute("DELETE FROM node_workspaces")
        db.execute("ALTER TABLE node_workspaces DROP COLUMN routed_work_key")
    with trial.running(HUB):
        until(lambda: "listening on" in (tmp_path / f"{HUB}.log").read_text())
        assert trial.close_task()["status"] == "closed"
        assert tree.is_dir() and not trial.ledger()
        with trial.running(NODE):
            trial.assert_clean(tree)
