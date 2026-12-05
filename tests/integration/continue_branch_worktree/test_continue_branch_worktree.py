# The workspace of a task that goes on from the branch of its open PR (resolve_workdir(branch=...)): which worktree it
# gets, and when it refuses instead of starting a branch of its own.
import json
import tempfile
import unittest
from pathlib import Path

from agent_runtime.adapters.executor_cli import OrcaWorktreeManager
from agent_runtime.adapters.executor_cli.worktree import CommandResult, _default_runner
from agent_runtime.adapters.storage_sqlite import SQLiteDatabase
from agent_runtime.adapters.storage_sqlite.workspaces import SQLiteWorkspaceStore
from tests.support.pr_delivery import git

BRANCH = "hb/task-9"


class TestContinueBranch(unittest.TestCase):
    def setUp(self):
        self.root = Path(self.enterContext(tempfile.TemporaryDirectory())).resolve()
        self.bare = self.root / "remote.git"
        git(self.root, "init", "-q", "--bare", "-b", "main", str(self.bare))
        seed = self._clone("seed")
        (seed / "a.txt").write_text("base\n")
        git(seed, "add", "-A")
        git(seed, "commit", "-qm", "base")
        git(seed, "push", "-q", "origin", "main")
        git(seed, "checkout", "-qb", BRANCH)
        git(seed, "commit", "-q", "--allow-empty", "-m", "delivered")
        git(seed, "push", "-q", "origin", BRANCH)
        self.delivered = git(seed, "rev-parse", "HEAD")
        self.seed = seed
        self.primary = self._clone("primary")
        db = SQLiteDatabase(":memory:")
        self.addCleanup(db.close)
        self.store = SQLiteWorkspaceStore(db)
        self.manager = OrcaWorktreeManager(workspace_store=self.store, backend="git",
                                           worktree_base_dir=self.root / "worktrees")

    def _clone(self, name):
        path = self.root / name
        git(self.root, "clone", "-q", str(self.bare), str(path))
        git(path, "config", "user.email", "t@example.invalid")
        git(path, "config", "user.name", "t")
        return path

    def resolve(self, key="feishu:thread:t1", branch=BRANCH):
        return self.manager.resolve_workdir(work_key=key, primary_checkout=self.primary, branch=branch)

    def test_a_stale_local_branch_is_fast_forwarded_to_the_pr(self):
        git(self.primary, "branch", BRANCH, "origin/main")
        workdir = self.resolve()
        self.assertEqual((workdir.name, git(workdir, "rev-parse", "HEAD")), ("hb-task-9", self.delivered))
        self.assertEqual(self.store.get("feishu:thread:t1").branch, BRANCH)

    def test_commits_only_this_machine_has_stay(self):
        git(self.primary, "fetch", "-q", "origin")
        git(self.primary, "branch", BRANCH, f"origin/{BRANCH}")
        git(self.primary, "checkout", "-q", BRANCH)
        git(self.primary, "commit", "-q", "--allow-empty", "-m", "unpushed")
        local = git(self.primary, "rev-parse", "HEAD")
        git(self.primary, "checkout", "-q", "main")
        self.assertEqual(git(self.resolve(), "rev-parse", "HEAD"), local)

    def test_the_branch_checked_out_outside_a_managed_worktree_is_refused(self):
        git(self.primary, "fetch", "-q", "origin")
        git(self.primary, "worktree", "add", "-q", "-b", BRANCH, str(self.root / "mine"), f"origin/{BRANCH}")
        with self.assertRaisesRegex(RuntimeError, "not a managed hb-\\* worktree"):
            self.resolve()

    def test_a_branch_another_task_works_on_is_refused(self):
        self.resolve(key="other-task")
        with self.assertRaisesRegex(RuntimeError, "it is the workspace of 'other-task'"):
            self.resolve()

    def test_an_unreachable_origin_is_not_taken_for_a_missing_branch(self):
        git(self.primary, "remote", "set-url", "origin", str(self.root / "gone.git"))
        with self.assertRaisesRegex(RuntimeError, "Cannot look up 'hb/task-9' on origin"):
            self.resolve()
        self.assertIsNone(self.store.get("feishu:thread:t1"))

    def test_a_branch_gone_everywhere_starts_a_branch_of_its_own(self):
        git(self.seed, "push", "-q", "origin", "--delete", BRANCH)
        workdir = self.resolve()
        self.assertNotEqual(self.store.get("feishu:thread:t1").branch, BRANCH)
        self.assertEqual(git(workdir, "rev-parse", "HEAD"), git(self.bare, "rev-parse", "main"))

    def test_only_hb_branches_are_continued(self):
        git(self.seed, "push", "-q", "origin", f"{BRANCH}:refs/heads/fix/rw-misc")
        self.resolve(branch="fix/rw-misc")
        self.assertTrue(self.store.get("feishu:thread:t1").branch.startswith("hb/task-"))

    def test_the_pr_branch_gone_everywhere_is_not_reborn_under_its_name(self):
        branch = self.resolve(key="issue:42", branch="hb/issue-42")
        self.assertEqual(self.store.get("issue:42").branch, "hb/issue-42-2")
        self.assertEqual(branch.name, "hb-issue-42-2")

    def test_a_directory_another_checkout_records_is_refused(self):
        git(self.primary, "fetch", "-q", "origin")
        tree = self.root / "worktrees" / "hb-task-9"
        git(self.primary, "worktree", "add", "-q", "-b", BRANCH, str(tree), f"origin/{BRANCH}")
        self.store.reserve_creating(work_key="elsewhere", repo_checkout=str(self.root / "other-checkout"),
                                    workdir=str(tree), branch="hb/task-3", inbox_id=None)
        with self.assertRaisesRegex(RuntimeError, "it is the workspace of 'elsewhere'"):
            self.resolve()


class TestContinueBranchWithOrca(TestContinueBranch):
    # Orca makes the worktree when the branch is new to this checkout, as it does for every other task.
    def setUp(self):
        super().setUp()
        self.created: list[list[str]] = []

        def runner(cmd, cwd):
            if cmd[:3] != ["orca", "worktree", "create"]:
                return _default_runner(cmd, cwd)
            self.created.append(list(cmd))
            path = self.root / "worktrees" / cmd[cmd.index("--name") + 1]
            branch = cmd[cmd.index("--branch") + 1]
            git(self.primary, "worktree", "add", "-q", "-b", branch, str(path), cmd[cmd.index("--base-branch") + 1])
            receipt = {"result": {"worktree": {"branch": f"refs/heads/{branch}", "path": str(path)}}}
            return CommandResult(returncode=0, stdout=json.dumps(receipt), stderr="")

        self.manager = OrcaWorktreeManager(workspace_store=self.store, backend="orca", runner=runner,
                                           worktree_base_dir=self.root / "worktrees")

    def test_orca_checks_out_the_pr_branch_at_its_head(self):
        workdir = self.resolve()
        self.assertEqual((workdir.name, git(workdir, "rev-parse", "HEAD")), ("hb-task-9", self.delivered))
        [cmd] = self.created
        self.assertEqual((cmd[cmd.index("--branch") + 1], cmd[cmd.index("--base-branch") + 1]), (BRANCH, self.delivered))
