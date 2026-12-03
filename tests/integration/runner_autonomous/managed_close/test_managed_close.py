import pytest

from tests.support.autonomous_cleanup import INBOX, KEY, CleanupTrial
from tests.support.coder_reviewer import git


@pytest.mark.parametrize("host", [False, True], ids=["remote-websocket", "include-host-node"])
def test_merged_managed_worktree_reclaimed_on_normal_close(tmp_path, host):
    trial = CleanupTrial(tmp_path, host=host)
    with trial.live():
        tree, branch = trial.write_tree()
        (tree / "delivered").write_text("merged\n")
        git(tree, "add", "delivered")
        git(tree, "commit", "-qm", "deliver")
        event = trial.post(INBOX, "merge", {"executor_id": "merge", "branch": branch, "text": "merge and close"}, KEY)
        trial.done(event)
        assert "merged into main" in trial.messages(INBOX)
        trial.assert_clean(tree)
        assert trial.rows("SELECT status FROM sessions WHERE inbox_id=?", (INBOX,)) == [("closed",)]
        if host:
            assert trial.rows("SELECT work_key FROM autonomous_worktrees", db="node-state/autonomous_workspaces.db") == []
        assert (trial.checkout / "delivered").read_text() == "merged\n"
        assert trial.rows("SELECT kept_ref FROM node_workspaces") == [("",)]
