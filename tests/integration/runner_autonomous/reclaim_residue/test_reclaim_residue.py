import os
import shlex
import shutil

from tests.support.autonomous_cleanup import CleanupTrial
from tests.support.mixed_node import until


def test_path_recreated_after_successful_git_removal_is_not_reclaimed(tmp_path):
    trial = CleanupTrial(tmp_path)
    git = shlex.quote(shutil.which("git", path=os.defpath))
    # Inject a filesystem race at the child-process boundary. Git really removes its linked worktree.
    script = tmp_path / "git"
    script.write_text(f"""#!/bin/sh
if [ "$1 $2" = "worktree remove" ]; then
    {git} "$@" || exit $?
    mkdir "$3" && echo newcomer > "$3/new-owner"
else
    exec {git} "$@"
fi
""")
    script.chmod(0o700)
    with trial.live():
        tree, _ = trial.write_tree()
        trial.close_task()
        until(lambda: "worktree remains" in trial.rows("SELECT result FROM node_workspaces")[0][0])
        assert (tree / "new-owner").read_text() == "newcomer\n"
        assert trial.ledger() == [("pending", trial.runner)]
        assert trial.affinity() == [(trial.runner,)]
        assert trial.rows("SELECT status FROM workspaces", db=trial.physical) == [("ready",)]
        assert len(trial.rows("SELECT work_key FROM autonomous_worktrees", db=trial.registry)) == 1
