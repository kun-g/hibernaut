import pytest

from tests.support.autonomous_cleanup import INBOX, KEY, CleanupTrial
from tests.support.sde_on_node import git
from tests.support.mixed_node import HUB, NODE, until


@pytest.mark.parametrize("action", ["external-close", "abandon"])
def test_disconnected_node_returns_recoverable_commit_on_reconnect(tmp_path, action):
    trial = CleanupTrial(tmp_path)
    with trial.running(HUB):
        with trial.running(NODE):
            until(trial.connected)
            tree, branch = trial.write_tree()
            (tree / "only-here").write_text("unmerged\n")
            git(tree, "add", "only-here")
            git(tree, "commit", "-qm", "unmerged")
            head = git(tree, "rev-parse", "HEAD")
            (tree / "draft").write_text("dirty\n")
        if action == "external-close":
            assert trial.close_task()["status"] == "closed"
        else:
            assert trial.call("abandon_delivery", work_key=f"{INBOX}/{KEY}", reason="withdrawn")["abandoned"]
        until(lambda: "offline" in trial.rows("SELECT result FROM node_workspaces")[0][0])
        assert trial.ledger() == [("pending", trial.runner)]
        assert (tree / "draft").exists()
        with trial.running(NODE):
            trial.assert_clean(tree)
            [(ref,)] = trial.rows("SELECT kept_ref FROM node_workspaces")
            assert ref == f"refs/hb-abandoned/{trial.runner}/{branch}"
            assert git(trial.repo, "rev-parse", f"{ref}^") == head
            assert git(trial.repo, "show", f"{ref}:only-here") == "unmerged"
            assert git(trial.repo, "show", f"{ref}:draft") == "dirty"
