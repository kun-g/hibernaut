from pathlib import Path

import pytest

from tests.support.autonomous_cleanup import CleanupTrial
from tests.support.mixed_node import until
from tests.support.sde_on_node import git


@pytest.mark.parametrize("fault", ["unsavable", "moved"])
def test_reclaim_refuses_lost_ownership_or_unsaved_changes(tmp_path, fault):
    trial = CleanupTrial(tmp_path)
    with trial.live():
        tree, _ = trial.write_tree()
        (tree / "draft").write_text("must survive")
        if fault == "moved":
            moved = tmp_path / "foreign-location"
            git(trial.checkout, "worktree", "move", str(tree), str(moved))
            tree.symlink_to(moved, target_is_directory=True)
            blocker = "not_owned"
        else:
            # A real concurrent Git index lock prevents the node from staging the draft.
            index = git(tree, "rev-parse", "--path-format=absolute", "--git-path", "index.lock")
            Path(index).touch(exist_ok=False)
            blocker = "leftovers_not_committed"
        trial.close_task()
        until(lambda: blocker in trial.rows("SELECT result FROM node_workspaces")[0][0])
        assert (tree / "draft").read_text() == "must survive"
        assert trial.ledger() == [("pending", trial.runner)]
        assert trial.affinity() == [(trial.runner,)]
        assert trial.rows("SELECT status FROM workspaces", db=trial.physical) == [("ready",)]
