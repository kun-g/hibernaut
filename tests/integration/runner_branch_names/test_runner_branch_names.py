# A writable node names a task's branch after the controller's: branch names are per repository, so another
# project's task with the same name does not push this one to a suffixed branch. Directories in one parent still do.
from __future__ import annotations

import subprocess
from pathlib import Path

from runner.config import NamespacePolicy, ProjectCheckout
from runner.worktree import GitWorktreeBackend, WorktreeManager

POLICY = NamespacePolicy(namespace="hb", prefix="hb", allowed_callers=("hibernaut",))


def _repo(path: Path) -> ProjectCheckout:
    path.mkdir(parents=True)
    for args in (("init", "-q", "-b", "main"), ("-c", "user.email=a@example.invalid", "-c", "user.name=a",
                                                "commit", "-q", "--allow-empty", "-m", "base")):
        subprocess.run(["git", "-c", "maintenance.auto=false", *args], cwd=path, check=True, capture_output=True)
    return ProjectCheckout(project_key=path.name, checkout_path=path, default_base_ref="main")


def _resolve(mgr: WorktreeManager, project: ProjectCheckout, work_key: str) -> tuple[str, str]:
    r = mgr.resolve(policy=POLICY, project=project, owner_scope=f"proj:{project.project_key}", work_key=work_key,
                    readonly=False, name_hint="issue-7")
    return r.branch, r.workdir.name


def test_same_task_name_in_two_projects_keeps_its_branch_name(tmp_path: Path) -> None:
    alpha, beta = _repo(tmp_path / "alpha"), _repo(tmp_path / "beta")
    mgr = WorktreeManager(db_path=tmp_path / "ws.db", backend=GitWorktreeBackend())
    try:
        assert _resolve(mgr, alpha, "github:o/alpha#7") == ("hb/issue-7", "hb-issue-7")
        assert _resolve(mgr, beta, "github:o/beta#7") == ("hb/issue-7", "hb-issue-7")
        # Within one project a second task of the same name still gets its own branch.
        assert _resolve(mgr, alpha, "github:o/alpha#70") == ("hb/issue-7-2", "hb-issue-7-2")
    finally:
        mgr.close()


def test_a_shared_worktree_root_still_keeps_directories_apart(tmp_path: Path) -> None:
    alpha, beta = _repo(tmp_path / "alpha"), _repo(tmp_path / "beta")
    mgr = WorktreeManager(db_path=tmp_path / "ws.db", backend=GitWorktreeBackend(), worktree_root=tmp_path / "trees")
    try:
        assert _resolve(mgr, alpha, "github:o/alpha#7") == ("hb/issue-7", "hb-issue-7")
        assert _resolve(mgr, beta, "github:o/beta#7") == ("hb/issue-7-2", "hb-issue-7-2")
    finally:
        mgr.close()
