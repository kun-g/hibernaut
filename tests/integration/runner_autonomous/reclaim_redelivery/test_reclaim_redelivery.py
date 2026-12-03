from tests.support.autonomous_cleanup import CleanupTrial
from tests.support.mixed_node import HUB, NODE, until
from tests.support.sde_on_node import git


def test_failed_bundle_import_replays_after_node_restart(tmp_path):
    trial = CleanupTrial(tmp_path)
    with trial.running(HUB):
        with trial.running(NODE):
            until(trial.connected)
            tree, _ = trial.write_tree()
            (tree / "draft").write_text("recover twice")
            # A real Git ref collides with the parent of the recovery ref.
            conflict = "refs/hb-abandoned/local-node"
            git(trial.repo, "update-ref", conflict, "HEAD")
            trial.close_task()
            until(lambda: "cannot write" in trial.rows("SELECT result FROM node_workspaces")[0][0])
            assert not tree.exists()
            assert trial.ledger() == [("pending", trial.runner)]
        git(trial.repo, "update-ref", "-d", conflict)
        with trial.running(NODE):
            trial.assert_clean(tree)
            [(ref,)] = trial.rows("SELECT kept_ref FROM node_workspaces")
            assert git(trial.repo, "show", f"{ref}:draft") == "recover twice"
