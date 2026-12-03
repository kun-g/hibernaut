import pytest

from tests.support.autonomous_cleanup import INBOX, KEY, CleanupTrial
from tests.support.coder_reviewer import git
from tests.support.mixed_node import until


@pytest.mark.parametrize("lease", ["shared-review", "exclusive-write"])
def test_node_holds_files_until_last_user_leaves(tmp_path, lease):
    trial = CleanupTrial(tmp_path)
    with trial.live():
        tree, _ = trial.write_tree()
        original = (tree / "calc.py").read_bytes()
        if lease == "shared-review":
            # Hold the deployed reviewer's child process after the real reviewer resolved the task's worktree.
            (tree / "change").write_text("review me")
            git(tree, "add", "change")
            git(tree, "commit", "-qm", "change under review")
            launcher = tmp_path / "claude"
            launcher.write_text(launcher.read_text().replace("exec ", 'touch "$(dirname "$0")/entered"\n'
                'while [ ! -f "$(dirname "$0")/release" ]; do sleep .03; done\nexec '))
            trial.post(INBOX, "review", {"executor_id": "review", "review_of": KEY,
                       "requirements": "inspect calculation", "base_ref": "main"}, "independent-review")
        else:
            (tmp_path / "hold-write").touch()
            trial.post(INBOX, "second-write", {"executor_id": "write", "text": "hold tree"}, KEY)
        until((tmp_path / "entered").exists)
        result = trial.call("abandon_delivery", work_key=f"{INBOX}/{KEY}", reason="withdrawn")
        assert result["abandoned"], result
        until(lambda: "blocked (run_active)" in trial.rows("SELECT result FROM node_workspaces")[0][0])
        assert trial.ledger() == [("pending", trial.runner)]
        assert (tree / "calc.py").read_bytes() == original
        (tmp_path / "release").touch()
        trial.assert_clean(tree)
