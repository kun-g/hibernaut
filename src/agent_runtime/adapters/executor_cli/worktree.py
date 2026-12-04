from __future__ import annotations

import json
import os
import re
import sqlite3
import subprocess
import threading
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from datetime import datetime, timedelta, UTC
from pathlib import Path
from typing import Literal, cast

from agent_runtime.adapters.executor_cli.attempt_notes import MergedPR
from agent_runtime.adapters.storage_sqlite.workspaces import SQLiteWorkspaceStore, WorkspaceRecord
from agent_runtime.core.ports import OutboxPort, SessionStorePort

WorktreeBackend = Literal["orca", "git"]

_GITHUB_ISSUE_RE = re.compile(r"^github:[^#]+#(\d+)$")
_ISSUE_RE = re.compile(r"^issue:(\d+)$")
_PR_RE = re.compile(r"^(?:github-pr:[^#]+#|pr:)(\d+)$")
_NAMING_LOCK = threading.Lock()


@dataclass(frozen=True, slots=True)
class CommandResult:
    returncode: int
    stdout: str
    stderr: str


CommandRunner = Callable[[Sequence[str], Path | None], CommandResult]


class WorkspaceIsolationError(RuntimeError):
    pass


@dataclass(frozen=True, slots=True)
class ReclaimResult:
    reclaimed: bool
    reason: str
    workdir: str | None = None
    # What happened to the task's local branch when a merged head was given; empty otherwise.
    branch: str = ""
    # The directory was already removed outside Hibernaut; reclaimed means only its record and sessions went, and
    # reason then says so for the owning inbox.
    gone: bool = False
    # The local ref an abandoned delivery's HEAD was kept in before its worktree went; empty otherwise.
    kept_ref: str = ""


def _default_runner(cmd: Sequence[str], cwd: Path | None) -> CommandResult:
    proc = subprocess.run(
        list(cmd),
        cwd=str(cwd) if cwd is not None else None,
        capture_output=True,
        text=True,
        check=False,
    )
    return CommandResult(returncode=proc.returncode, stdout=proc.stdout, stderr=proc.stderr)


def _present(path: Path) -> bool:
    return path.exists() or path.is_symlink()


def derive_worktree_names(
    work_key: str,
    task_seq: int,
    existing_dir_names: set[str],
) -> tuple[str, str]:
    # Minimal readable names without repo prefix or hash: hb-issue-<N>, hb-pr-<N>, hb-task-<seq>.
    pr_match = _PR_RE.match(work_key)
    issue_match = _GITHUB_ISSUE_RE.match(work_key) or _ISSUE_RE.match(work_key)

    if pr_match:
        base_suffix = f"pr-{pr_match.group(1)}"
    elif issue_match:
        base_suffix = f"issue-{issue_match.group(1)}"
    else:
        base_suffix = f"task-{task_seq}"

    dir_name = f"hb-{base_suffix}"
    branch_name = f"hb/{base_suffix}"
    if dir_name not in existing_dir_names:
        return dir_name, branch_name

    counter = 2
    while f"{dir_name}-{counter}" in existing_dir_names:
        counter += 1
    return f"{dir_name}-{counter}", f"{branch_name}-{counter}"


def task_worktree_refusal(
    store: SQLiteWorkspaceStore, workdir: str | Path, workspace: str, runner: CommandRunner | None = None
) -> str | None:
    # None when workdir is the worktree Hibernaut made for the task keyed `workspace`: its ready record, at the path
    # resolved when it was made, still a real directory there (not a symbolic link to elsewhere), an hb-* worktree
    # of the record's checkout on its hb/* branch. A worktree of another task, or any other directory, is refused.
    record = store.get(workspace)
    if record is None or record.status != "ready":
        return f"workspace {workspace!r} has no ready record"
    canonical = record.workdir
    resolved = os.path.realpath(workdir)
    if os.path.realpath(canonical) != canonical:
        return f"the recorded worktree {canonical} of {workspace!r} now resolves to {os.path.realpath(canonical)}"
    if resolved != canonical:
        return f"{workdir} resolves to {resolved}, not the worktree {canonical} recorded for {workspace!r}"
    path = Path(canonical)
    primary = Path(os.path.realpath(record.repo_checkout))
    if path == primary or primary in path.parents or not path.name.startswith("hb-") or not record.branch.startswith("hb/"):
        return f"{path} is not a managed hb-* worktree of {primary} (branch {record.branch!r})"
    listed = (runner or _default_runner)(["git", "worktree", "list", "--porcelain", "-z"], primary)
    if listed.returncode != 0:
        return f"cannot list the worktrees of {primary}: {listed.stderr.strip()}"
    for entry in listed.stdout.split("\0\0"):
        fields = dict(field.split(" ", 1) for field in entry.split("\0") if " " in field)
        listed_path = fields.get("worktree")
        if fields.get("branch") == f"refs/heads/{record.branch}" and listed_path is not None:
            if os.path.realpath(listed_path) == canonical:
                return None
    return f"git in {primary} does not list {path} as the worktree of {record.branch!r}"


class OrcaWorktreeManager:
    def __init__(
        self,
        *,
        workspace_store: SQLiteWorkspaceStore,
        session_store: SessionStorePort | None = None,
        backend: WorktreeBackend = "orca",
        create_terminal: bool = False,
        runner: CommandRunner | None = None,
        worktree_base_dir: str | Path | None = None,
        reclaim_stale_after_seconds: float = 600.0,
        usage: Callable[[str], list[str]] | None = None,
        node_owned: Callable[[str | None, str], bool] | None = None,
        primary_inbox_id: str | None = None,
        isolate_inboxes: bool = False,
        settle: Callable[[str, str, Callable[[], Sequence[MergedPR]]], None] | None = None,
    ) -> None:
        # isolate_inboxes: the project serves several inboxes from one checkout, so each (inbox, work_key) writes
        # only in its own managed hb-* worktree. The primary inbox keeps the bare work_key, as before isolation.
        if isolate_inboxes and not primary_inbox_id:
            raise ValueError("isolate_inboxes needs the project's primary_inbox_id")
        self._primary_inbox_id = primary_inbox_id
        self._isolate = isolate_inboxes
        self._store = workspace_store
        # Reports who else still needs a task's worktree (reviewers, queued events, an unfinished delivery).
        self._node_owned = node_owned
        self._usage = usage
        # Told of a workspace, its inbox, and how to find out which PRs of its branch were merged: in every sweep, and
        # before it goes.
        self._settle = settle
        self._session_store = session_store
        self._reclaim_stale_after_seconds = reclaim_stale_after_seconds
        self._backend: WorktreeBackend = backend
        self._create_terminal = create_terminal
        self._runner: CommandRunner = runner or _default_runner
        self._worktree_base_dir = (
            Path(worktree_base_dir).resolve() if worktree_base_dir is not None else None
        )

    @property
    def isolates_inboxes(self) -> bool:
        return self._isolate

    def workspace_key(self, inbox_id: str | None, work_key: str) -> str:
        # The workspaces-table key for a task; equal to work_key unless another inbox of an isolated project asks.
        if not self._isolate or inbox_id is None or inbox_id == self._primary_inbox_id:
            return work_key
        return f"{inbox_id}/{work_key}"

    def resolve_workdir(
        self,
        *,
        work_key: str,
        primary_checkout: str | Path,
        explicit_workdir: str | Path | None = None,
        inbox_id: str | None = None,
        branch: str | None = None,
    ) -> Path:
        # branch: the hb/* branch of the task's open PR when the task has no workspace here yet (it ran on another
        # machine before); its new workspace goes on from that branch instead of starting one of its own.
        if not self._isolate:
            # Priority 1: explicit read-only / review override skips worktree creation entirely.
            if explicit_workdir is not None:
                return Path(explicit_workdir).resolve()
            return self._resolve_managed(work_key, work_key, Path(primary_checkout).resolve(), inbox_id, branch)
        if inbox_id is None:
            raise WorkspaceIsolationError(f"workspace for {work_key!r} requested without its inbox_id")
        key = self.workspace_key(inbox_id, work_key)
        primary = Path(primary_checkout).resolve()
        if explicit_workdir is not None:
            # Only the task's own managed worktree may be named explicitly; anything else could be shared.
            record = self._owned_record(key, inbox_id)
            requested = Path(explicit_workdir).resolve()
            if record is None or record.status != "ready" or Path(record.workdir).resolve() != requested:
                raise WorkspaceIsolationError(
                    f"explicit_workdir {requested} refused for {inbox_id!r}: a project serving several inboxes "
                    f"writes only in the managed hb-* worktree of {work_key!r} owned by that inbox"
                )
        workdir = self._resolve_managed(key, work_key, primary, inbox_id, branch)
        self._check_isolated(workdir, primary, inbox_id)
        return workdir

    def assert_writable(self, *, inbox_id: str, work_key: str, workdir: str | Path) -> None:
        # Re-checked before a resumed or retried launch, whose workdir comes from a checkpoint.
        if not self._isolate:
            return
        key = self.workspace_key(inbox_id, work_key)
        record = self._owned_record(key, inbox_id)
        path = Path(workdir).resolve()
        if record is None or record.status != "ready" or Path(record.workdir).resolve() != path:
            raise WorkspaceIsolationError(
                f"{path} is not the managed worktree of {work_key!r} owned by {inbox_id!r}; refusing to write there"
            )
        self._check_isolated(path, Path(record.repo_checkout).resolve(), inbox_id)

    def _owned_record(self, key: str, inbox_id: str) -> WorkspaceRecord | None:
        record = self._store.get(key)
        if record is None:
            return None
        if record.inbox_id is None:
            # A row from before ownership was recorded: only the inbox whose sessions alone used it adopts it.
            others = self._store.session_inboxes(key) - {inbox_id}
            if others or not self._store.claim_owner(key, inbox_id):
                raise WorkspaceIsolationError(
                    f"workspace {key!r} at {record.workdir} was used by {', '.join(sorted(others)) or 'another inbox'}; "
                    f"{inbox_id!r} cannot write there"
                )
            return self._store.get(key)
        if record.inbox_id != inbox_id:
            raise WorkspaceIsolationError(
                f"workspace {key!r} at {record.workdir} belongs to {record.inbox_id!r}, not {inbox_id!r}"
            )
        return record

    @staticmethod
    def _check_isolated(workdir: Path, primary: Path, inbox_id: str) -> None:
        if workdir == primary or not workdir.name.startswith("hb-"):
            raise WorkspaceIsolationError(
                f"{workdir} is not a managed hb-* worktree of {primary}; {inbox_id!r} cannot write there"
            )

    def _resolve_managed(
        self, key: str, work_key: str, primary: Path, inbox_id: str | None, branch: str | None = None
    ) -> Path:
        # inbox_id is recorded as the owner of a new row; only isolation enforces it on existing rows.
        existing = self._owned_record(key, inbox_id) if self._isolate and inbox_id is not None else self._store.get(key)

        branches = self._registered_worktrees(primary)
        if existing is not None:
            if Path(existing.repo_checkout).resolve() != primary or existing.status == "reclaiming":
                raise RuntimeError(f"Cannot reuse workspace {key!r} in {primary}: {existing}")
            if existing.branch in branches:
                actual = self._worktree_path(branches, primary, existing.branch)
                if existing.status != "ready" or str(actual) != existing.workdir:
                    self._store.mark_ready(key, workdir=str(actual), branch=existing.branch)
                if branch and branch == existing.branch:
                    # A handover retried after its first turn failed: the PR may have moved meanwhile.
                    self._catch_up(actual, branch)
                return actual
            if existing.status == "ready":
                raise RuntimeError(f"No registered worktree for {existing.branch!r} in {primary}")
        if branch and branch.startswith("hb/") and (existing is None or existing.branch == branch):
            continued = self._continue_branch(key, primary, inbox_id, branch, branches, existing)
            if continued is not None:
                return continued

        # Priority 3: dynamic creation with Safety 1 (creating intent) + Safety 2 (path persistence).
        self._runner(["git", "fetch", "origin"], primary)
        base_commit = self._resolve_base_commit(primary)

        base_dir = self._worktree_base_dir if self._worktree_base_dir is not None else primary.parent
        if existing is None:
            # Naming and reservation are one step: concurrent inboxes with the same work_key get distinct names.
            with _NAMING_LOCK:
                existing_names = self._taken_names(primary, base_dir)
                if branch:
                    # The PR's branch, gone everywhere, is not reborn from the base under its old name.
                    existing_names.add(branch.replace("hb/", "hb-", 1))
                dir_name, branch_name = derive_worktree_names(work_key, self._store.next_task_seq(), existing_names)
                expected_workdir = (base_dir / dir_name).resolve()
                self._store.reserve_creating(
                    work_key=key, repo_checkout=str(primary), workdir=str(expected_workdir), branch=branch_name,
                    inbox_id=inbox_id,
                )
        else:
            expected_workdir = Path(existing.workdir)
            dir_name, branch_name = expected_workdir.name, existing.branch

        reported_path = None
        if self._backend == "orca":
            branch_name, reported_path = self._create_via_orca(
                primary=primary,
                dir_name=dir_name,
                base_commit=base_commit,
                branch_name=branch_name,
            )
            if branch_name in branches:
                raise RuntimeError(f"Orca returned a previously registered worktree for {branch_name!r}")
        else:
            self._create_via_git(
                primary=primary,
                expected_workdir=expected_workdir,
                base_commit=base_commit,
                branch_name=branch_name,
            )

        actual_workdir = self._worktree_path(self._registered_worktrees(primary), primary, branch_name)
        if reported_path is not None and reported_path != actual_workdir:
            raise RuntimeError(f"Orca returned {reported_path} for {branch_name!r}, Git registered {actual_workdir}")
        self._store.mark_ready(key, workdir=str(actual_workdir), branch=branch_name)
        if self._backend == "orca" and self._create_terminal:
            self._runner(["orca", "terminal", "create", "--workdir", str(actual_workdir)], primary)
        return actual_workdir

    def _taken_names(self, primary: Path, base_dir: Path) -> set[str]:
        names = {Path(r.workdir).name for r in self._store.list_by_repo(str(primary))}
        refs = self._runner(["git", "for-each-ref", "--format=%(refname:strip=2)", "refs/heads/hb/"], primary)
        if refs.returncode != 0:
            raise RuntimeError(f"Cannot list local branches in {primary}: {refs.stderr.strip()}")
        names.update(name.replace("hb/", "hb-", 1) for name in refs.stdout.splitlines())
        if base_dir.is_dir():
            names.update(p.name for p in base_dir.iterdir() if p.is_dir())
        return names

    def _commit(self, primary: Path, ref: str) -> str:
        res = self._runner(["git", "rev-parse", "--verify", "--quiet", f"{ref}^{{commit}}"], primary)
        return res.stdout.strip() if res.returncode == 0 else ""

    def _origin_head(self, primary: Path, branch: str) -> str:
        # The branch's commit on origin, fetched; "" when origin (or the remote itself) has no such branch.
        if self._runner(["git", "remote", "get-url", "origin"], primary).returncode != 0:
            return ""
        listed = self._runner(["git", "ls-remote", "--exit-code", "origin", f"refs/heads/{branch}"], primary)
        if listed.returncode == 2:
            return ""
        if listed.returncode != 0:
            # Unknown is not absent: starting a branch of its own here would open a second PR.
            raise RuntimeError(f"Cannot look up {branch!r} on origin: {listed.stderr.strip()}")
        fetched = self._runner(["git", "fetch", "--quiet", "origin", f"+refs/heads/{branch}:refs/remotes/origin/{branch}"],
                               primary)
        if fetched.returncode != 0:
            raise RuntimeError(f"Cannot fetch {branch!r} from origin: {fetched.stderr.strip()}")
        return self._commit(primary, f"refs/remotes/origin/{branch}")

    def _claim(self, key: str, primary: Path, inbox_id: str | None, branch: str, workdir: Path,
               existing: WorkspaceRecord | None) -> None:
        # Under _NAMING_LOCK: no other task may hold the branch (in this checkout) or the directory (in any).
        self._unclaimed(key, primary, branch, workdir)
        if existing is None:
            self._store.reserve_creating(work_key=key, repo_checkout=str(primary), workdir=str(workdir), branch=branch,
                                         inbox_id=inbox_id)

    def _unclaimed(self, key: str, primary: Path, branch: str, workdir: Path | None) -> None:
        for r in self._store.list_all():
            same_repo = Path(r.repo_checkout).resolve() == primary
            if r.work_key != key and ((same_repo and r.branch == branch)
                                      or (workdir is not None and Path(r.workdir).resolve() == workdir)):
                raise RuntimeError(f"Cannot continue {branch!r} for {key!r}: it is the workspace of {r.work_key!r}")

    def _continue_branch(
        self, key: str, primary: Path, inbox_id: str | None, branch: str, branches: dict[str, list[Path]],
        existing: WorkspaceRecord | None,
    ) -> Path | None:
        # The workspace of a task whose open PR is on `branch`: the worktree this checkout has on it, else a new one
        # checked out from origin. None when neither this checkout nor origin has the branch: nothing to go on from.
        # Checked first, so another task's branch is neither moved nor taken for missing; again when claiming.
        self._unclaimed(key, primary, branch, None)
        if branch in branches:
            path = self._worktree_path(branches, primary, branch)
            if not path.name.startswith("hb-"):
                raise RuntimeError(f"Cannot continue {branch!r} for {key!r}: it is checked out at {path}, which is "
                                   "not a managed hb-* worktree")
            with _NAMING_LOCK:
                self._claim(key, primary, inbox_id, branch, path, existing)
                self._store.mark_ready(key, workdir=str(path), branch=branch)
            self._catch_up(path, branch)
            return path
        remote = self._origin_head(primary, branch)
        local = self._commit(primary, f"refs/heads/{branch}")
        if not remote and not local:
            return None
        base_dir = self._worktree_base_dir if self._worktree_base_dir is not None else primary.parent
        with _NAMING_LOCK:
            if existing is None:
                own = branch.replace("hb/", "hb-", 1)
                # The branch's own local ref is not a clash; anything else using the name is.
                taken = self._taken_names(primary, base_dir) - {own}
                dir_name, counter = own, 2
                while dir_name in taken or _present(base_dir / dir_name):
                    dir_name, counter = f"{own}-{counter}", counter + 1
                workdir = (base_dir / dir_name).resolve()
            else:
                workdir = Path(existing.workdir)
            self._claim(key, primary, inbox_id, branch, workdir, existing)
            if local and remote and local != remote and self._runner(
                    ["git", "merge-base", "--is-ancestor", local, remote], primary).returncode == 0:
                # Only once claimed, and only a fast-forward: commits the local branch has beyond origin stay, and
                # the push reports a divergence.
                self._runner(["git", "update-ref", f"refs/heads/{branch}", remote, local], primary)
        reported = None
        if not local and self._backend == "orca":
            made, reported = self._create_via_orca(primary=primary, dir_name=workdir.name, base_commit=remote,
                                                   branch_name=branch)
            if made != branch:
                # Not this task's branch: take the tree and the branch away again, so nothing is left unrecorded.
                removed = self._runner(["orca", "worktree", "rm", "--worktree", f"path:{reported}"], primary)
                if removed.returncode == 0:
                    self._runner(["git", "branch", "-D", made], primary)
                left = "" if removed.returncode == 0 else f"; {reported} on {made} is left, remove it by hand"
                raise RuntimeError(f"Orca made {made!r} instead of checking out {branch!r}{left}")
        else:
            # Orca creates a new branch; one this checkout already has is added with git.
            cmd = (["git", "worktree", "add", str(workdir), branch] if local
                   else ["git", "worktree", "add", "--no-track", "-b", branch, str(workdir), remote])
            res = self._runner(cmd, primary)
            if res.returncode != 0:
                raise RuntimeError(f"git worktree add failed: {res.stderr.strip()}")
        actual = self._worktree_path(self._registered_worktrees(primary), primary, branch)
        if reported is not None and reported != actual:
            raise RuntimeError(f"Orca returned {reported} for {branch!r}, Git registered {actual}")
        with _NAMING_LOCK:
            # Orca chooses the path itself: it may not be the one claimed.
            self._unclaimed(key, primary, branch, actual)
            self._store.mark_ready(key, workdir=str(actual), branch=branch)
        if self._backend == "orca" and self._create_terminal:
            self._runner(["orca", "terminal", "create", "--workdir", str(actual)], primary)
        return actual

    def _catch_up(self, workdir: Path, branch: str) -> None:
        # A clean worktree behind the PR (pushed from another machine meanwhile) moves up to it; anything else is left
        # for the push to report. Best effort: this machine has the work even when origin cannot be reached.
        try:
            remote = self._origin_head(workdir, branch)
        except RuntimeError:
            return
        head = self._commit(workdir, "HEAD")
        if not remote or remote == head:
            return
        clean = self._runner(["git", "status", "--porcelain", "--untracked-files=all"], workdir)
        if clean.returncode == 0 and not clean.stdout.strip():
            self._runner(["git", "merge", "--ff-only", "--quiet", remote], workdir)

    def reclaim(
        self,
        work_key: str,
        *,
        notify_outbox: OutboxPort | None = None,
        inbox_id: str | None = None,
        merged_head: str | None = None,
        abandoned_head: str | None = None,
    ) -> ReclaimResult:
        # Safety 3: dual ownership check (DB record + 'hb-' basename prefix) + 3 safety gates.
        # work_key is the sessions' key; with inbox_id it maps to the inbox's workspace, without it it is the
        # workspaces-table key itself (as hibernaut_list_workspaces shows it).
        # merged_head: the head a delivery saw merged; given, the task's local branch goes with the worktree.
        # abandoned_head: the HEAD a person abandoned the delivery at; given, gate 4 lets unpushed commits go only
        # while HEAD is still exactly there, after keeping it in a local ref, and the local branch goes too.
        key = self.workspace_key(inbox_id, work_key)
        record = self._store.get(key)
        if record is None:
            return ReclaimResult(reclaimed=False, reason="workspace not managed in workspaces table")
        if self._node_owned and self._node_owned(record.inbox_id, key):
            return ReclaimResult(reclaimed=False, reason="the autonomous node owns this workspace", workdir=record.workdir)
        if self._isolate and inbox_id is not None and record.inbox_id not in (None, inbox_id):
            msg = f"Refused reclaim for '{record.workdir}': owned by {record.inbox_id!r}, not {inbox_id!r}"
            self._alert(notify_outbox, inbox_id, msg)
            return ReclaimResult(reclaimed=False, reason=msg, workdir=record.workdir)
        self.settle(record)
        sessions_key, owner = self._users_scope(record, work_key, inbox_id)
        workdir = Path(record.workdir)
        if not _present(workdir):
            return self._forget_removed(
                record, key, sessions_key, owner, notify_outbox, inbox_id, merged_head,
            )
        refusal = self._refusal(sessions_key, record.branch, record.repo_checkout, workdir, owner, key, abandoned_head)
        if refusal is not None:
            self._alert(notify_outbox, inbox_id, refusal)
            return ReclaimResult(reclaimed=False, reason=refusal, workdir=record.workdir)

        stale_before = (
            datetime.now(UTC) - timedelta(seconds=self._reclaim_stale_after_seconds)
        ).isoformat()
        claim = self._store.claim_for_reclaim(
            key,
            seen_updated_at=record.updated_at,
            stale_before=stale_before,
        )
        if claim is None:
            return ReclaimResult(
                reclaimed=False,
                reason="workspace changed or is being reclaimed by another caller",
                workdir=record.workdir,
            )
        # The gates ran before the claim; a session, event or commit may have arrived since.
        late = self._refusal(sessions_key, record.branch, record.repo_checkout, workdir, owner, key, abandoned_head)
        if late is not None:
            self._store.release_reclaim(key, claim=claim, status=record.status)
            msg = f"{late} (on recheck after claiming the worktree)"
            self._alert(notify_outbox, inbox_id, msg)
            return ReclaimResult(reclaimed=False, reason=msg, workdir=record.workdir)
        primary = Path(record.repo_checkout)
        heartbeat = _ClaimHeartbeat(
            self._store,
            key,
            claim,
            interval_seconds=self._reclaim_stale_after_seconds / 3,
        )
        try:
            if self._backend == "orca":
                rm_cmd = ["orca", "worktree", "rm", "--worktree", f"path:{workdir}"]
                rm_res = self._runner([*rm_cmd, "--delete-branch"] if merged_head else rm_cmd, primary)
            else:
                rm_res = self._runner(["git", "worktree", "remove", str(workdir)], primary)
        except BaseException:
            self._store.release_reclaim(key, claim=heartbeat.stop(), status=record.status)
            raise
        claim = heartbeat.stop()
        if rm_res.returncode != 0:
            self._store.release_reclaim(key, claim=claim, status=record.status)
            msg = f"Failed to remove worktree '{workdir}': {rm_res.stderr.strip()}"
            self._alert(notify_outbox, inbox_id, msg)
            return ReclaimResult(reclaimed=False, reason=msg, workdir=record.workdir)

        # Only the claim holder may drop the record; a takeover may have re-registered the key.
        if not self._store.finish_reclaim(key, claim=claim):
            msg = f"Reclaim of '{workdir}' lost its claim; record left to its new owner"
            self._alert(notify_outbox, inbox_id, msg)
            return ReclaimResult(reclaimed=False, reason=msg, workdir=record.workdir)
        branch, kept_ref, deleted = "", "", True
        if merged_head:
            deleted, branch = self._delete_local_branch(primary, record.branch, merged_head)
        elif abandoned_head:
            # Removing the worktree leaves the branch, which still holds the unpushed commits. The ref is written only
            # now that this reclaim went through, and the branch goes only once the ref keeps them instead.
            kept_ref, why = self._keep_abandoned(primary, record.branch, abandoned_head)
            if kept_ref:
                deleted, branch = self._delete_local_branch(primary, record.branch, abandoned_head, kept_ref=kept_ref)
            else:
                deleted, branch = False, f"local branch {record.branch} kept: {why}"
        if not deleted:
            self._alert(notify_outbox, inbox_id, f"Reclaimed '{workdir}'; {branch}")
        return ReclaimResult(reclaimed=True, reason="reclaimed", workdir=record.workdir, branch=branch,
                             kept_ref=kept_ref)

    def _forget_removed(
        self,
        record: WorkspaceRecord,
        key: str,
        sessions_key: str,
        owner: str | None,
        outbox: OutboxPort | None,
        inbox_id: str | None,
        merged_head: str | None,
    ) -> ReclaimResult:
        # The directory was removed outside Hibernaut (by hand, by Orca, by an older flow). Nothing on disk is left to
        # protect, so gates 0 and 2-4 and the merge evidence no longer apply: the sessions bound to it cannot resume
        # there and are closed. What would still run against it (gate 1) keeps the record until it settles.
        workdir = Path(record.workdir)

        def refused(reason: str) -> ReclaimResult:
            self._alert(outbox, inbox_id, reason)
            return ReclaimResult(reclaimed=False, reason=reason, workdir=record.workdir)

        if not workdir.name.startswith("hb-"):
            return refused(f"Refused reclaim for '{workdir}': directory name lacks 'hb-' prefix")
        blocked = self._usage_gate(sessions_key, key) or self._still_registered(record)
        if blocked is not None:
            return refused(blocked)

        stale_before = (
            datetime.now(UTC) - timedelta(seconds=self._reclaim_stale_after_seconds)
        ).isoformat()
        claim = self._store.claim_for_reclaim(key, seen_updated_at=record.updated_at, stale_before=stale_before)
        if claim is None:
            return ReclaimResult(
                reclaimed=False,
                reason="workspace changed or is being reclaimed by another caller",
                workdir=record.workdir,
            )
        late = self._usage_gate(sessions_key, key)
        if late is None and _present(workdir):
            late = f"Skipped reclaim for '{workdir}': the directory exists again"
        if late is not None:
            self._store.release_reclaim(key, claim=claim, status=record.status)
            return refused(f"{late} (on recheck after claiming the worktree)")
        # Closed while the claim is held: a worker resolving this workspace meanwhile is refused, not handed a new one.
        closed = self._close_sessions(sessions_key, owner)
        if not self._store.finish_reclaim(key, claim=claim):
            return refused(f"Forgetting the removed '{workdir}' lost its claim; record left to its new owner")
        branch = ""
        if merged_head:
            _, branch = self._delete_local_branch(Path(record.repo_checkout), record.branch, merged_head)
        sessions = f"closed sessions {', '.join(closed)}" if closed else "no sessions closed"
        msg = f"Worktree '{workdir}' no longer exists (removed outside Hibernaut): record removed; {sessions}"
        if branch:
            msg = f"{msg}; {branch}"
        self._alert(outbox, inbox_id or record.inbox_id, msg)
        return ReclaimResult(reclaimed=True, reason=msg, workdir=record.workdir, branch=branch, gone=True)

    def _still_registered(self, record: WorkspaceRecord) -> str | None:
        # Why a removed directory may not be forgotten yet: git (after a prune) or Orca still lists it, or cannot say.
        primary = Path(record.repo_checkout)
        workdir = Path(record.workdir).resolve()
        listed = self._git_worktree_paths(primary)
        if listed is not None and workdir in listed:
            self._runner(["git", "worktree", "prune"], primary)
            listed = self._git_worktree_paths(primary)
        if listed is None:
            return f"Skipped reclaim for '{workdir}': the directory is gone but git cannot list worktrees in {primary}"
        if workdir in listed:
            return (f"Skipped reclaim for '{workdir}': the directory is gone but git still registers it after "
                    "'git worktree prune' (locked?)")
        if self._backend == "orca":
            orca = self._orca_worktree_paths(primary)
            if orca is None:
                return f"Skipped reclaim for '{workdir}': the directory is gone but Orca could not list its worktrees"
            if workdir in orca:
                return f"Skipped reclaim for '{workdir}': the directory is gone but Orca still lists it"
        return None

    def _git_worktree_paths(self, primary: Path) -> set[Path] | None:
        if not primary.is_dir():
            return None
        res = self._runner(["git", "worktree", "list", "--porcelain", "-z"], primary)
        if res.returncode != 0:
            return None
        return {
            Path(field.removeprefix("worktree ")).resolve()
            for field in res.stdout.split("\0")
            if field.startswith("worktree ")
        }

    def _orca_worktree_paths(self, primary: Path) -> set[Path] | None:
        res = self._runner(["orca", "worktree", "list", "--repo", f"path:{primary}", "--limit", "1000", "--json"], primary)
        if res.returncode != 0:
            return None
        try:
            reply = json.loads(res.stdout)
            result = reply["result"]
            rows = result["worktrees"]
        except (ValueError, KeyError, TypeError):
            return None
        if reply.get("ok") is False or result.get("truncated") or not isinstance(rows, list):
            return None
        paths: set[Path] = set()
        for row in cast(list[object], rows):
            path = cast(dict[str, object], row).get("path") if isinstance(row, dict) else None
            if isinstance(path, str) and path:
                paths.add(Path(path).resolve())
        return paths

    def _close_sessions(self, work_key: str, owner: str | None) -> list[str]:
        if self._session_store is None:
            return []
        closed: list[str] = []
        for status in ("active", "suspended"):
            for session in self._session_store.list_sessions(inbox_id=owner, status=status):
                if session.work_key == work_key:
                    self._session_store.close_session(session.session_id)
                    closed.append(session.session_id)
        return sorted(closed)

    def _delete_local_branch(self, primary: Path, branch: str, head: str, *, kept_ref: str = "") -> tuple[bool, str]:
        # Orca keeps a branch it cannot prove merged, and `git branch -d` refuses a squash-merged one; the delivery's
        # merged head is that proof, so only a branch still at exactly that head is force-deleted. With kept_ref the
        # head is an abandoned one, already kept in that ref.
        what = "abandoned head" if kept_ref else "merged head"
        done = f"kept as {kept_ref}" if kept_ref else f"merged as {head[:12]}"
        tip_res = self._runner(["git", "rev-parse", "--verify", "--quiet", f"refs/heads/{branch}^{{commit}}"], primary)
        tip = tip_res.stdout.strip() if tip_res.returncode == 0 else ""
        if not tip:
            return True, f"deleted local branch {branch}" + (f" ({done})" if kept_ref else "")
        if self._runner(["git", "branch", "-d", branch], primary).returncode == 0:
            return True, f"deleted local branch {branch}" + (f" ({done})" if kept_ref else "")
        if tip != head:
            return False, f"local branch {branch} kept: it is at {tip[:12]}, not the {what} {head[:12]}"
        res = self._runner(["git", "branch", "-D", branch], primary)
        if res.returncode != 0:
            return False, f"local branch {branch} kept: {res.stderr.strip()}"
        return True, f"deleted local branch {branch} ({done})"

    def _keep_abandoned(self, primary: Path, branch: str, head: str) -> tuple[str, str]:
        # (ref, "") once head is in refs/hb-abandoned/<branch>, or in refs/hb-abandoned/<branch>-<full head> when that
        # ref already keeps another commit (the full name: an abbreviation can be shared by two abandoned commits);
        # an existing ref is never moved. ("", why) when neither keeps head nor could be written.
        for ref in (f"refs/hb-abandoned/{branch}", f"refs/hb-abandoned/{branch}-{head}"):
            current = self._runner(["git", "rev-parse", "--verify", "--quiet", f"{ref}^{{commit}}"], primary)
            kept = current.stdout.strip() if current.returncode == 0 else ""
            if kept == head:
                return ref, ""
            if kept:
                continue
            # An empty old value: created only if absent, so a concurrent writer is never overwritten.
            if self._runner(["git", "update-ref", ref, head, ""], primary).returncode == 0:
                return ref, ""
        return "", f"could not keep the abandoned HEAD {head[:12]} of '{branch}' in a refs/hb-abandoned/ ref"

    def _users_scope(self, record: WorkspaceRecord, work_key: str, inbox_id: str | None) -> tuple[str, str | None]:
        # The sessions' work_key and the owning inbox whose sessions count, for a record found by its storage key.
        sessions_key = work_key
        if inbox_id is None and record.inbox_id and record.work_key.startswith(f"{record.inbox_id}/"):
            sessions_key = record.work_key.removeprefix(f"{record.inbox_id}/")
        owner = (record.inbox_id or inbox_id or self._primary_inbox_id) if self._isolate else None
        return sessions_key, owner

    def workspace_record(self, key: str) -> WorkspaceRecord | None:
        return self._store.get(key)

    def in_use(self, record: WorkspaceRecord, *, usage: Callable[[str], list[str]] | None = None) -> str | None:
        # Gates 0 and 1 only, read from the database: why the worktree cannot go yet, or None. usage replaces the
        # configured gate 1 reader for this call.
        sessions_key, owner = self._users_scope(record, record.work_key, None)
        return self._in_use(sessions_key, owner, record.work_key, usage)

    def abandon_refusal(self, record: WorkspaceRecord, activity: Callable[[str], list[str]]) -> tuple[str | None, str]:
        # (why the delivery of this worktree may not be abandoned now, its HEAD). Read-only: gates 0-3 with activity
        # as gate 1, so the unfinished delivery being given up does not hold it, and no PR merged at that HEAD.
        busy = self.in_use(record, usage=activity)
        if busy is not None:
            return busy, ""
        workdir, primary, branch = Path(record.workdir), Path(record.repo_checkout), record.branch
        cwd = workdir if workdir.is_dir() else primary
        open_prs = self._pr_list(branch, "open", "number", cwd)
        if open_prs is None:
            return f"could not check for open PRs on '{branch}'", ""
        if open_prs:
            numbers = ", ".join(f"#{pr.get('number')}" for pr in open_prs)
            return f"branch '{branch}' has open PR(s) {numbers}; close them first", ""
        if workdir.is_dir():
            status = self._runner(["git", "status", "--porcelain", "--untracked-files=all"], workdir)
            if status.returncode != 0 or status.stdout.strip():
                return f"uncommitted changes present in '{workdir}'; commit or discard them first", ""
            res = self._runner(["git", "rev-parse", "HEAD"], workdir)
        else:
            res = self._runner(["git", "rev-parse", "--verify", "--quiet", f"refs/heads/{branch}^{{commit}}"], primary)
        head = res.stdout.strip() if res.returncode == 0 else ""
        if workdir.is_dir() and not head:
            return f"could not read the HEAD of '{workdir}'", ""
        if head:
            merged = self._pr_list(branch, "merged", "number,headRefOid", cwd)
            if merged is None:
                return f"could not check for merged PRs on '{branch}'", ""
            if any(pr.get("headRefOid") == head for pr in merged):
                return f"a PR of '{branch}' is merged at its HEAD {head[:12]}; nothing to abandon", ""
        return None, head

    def settle(self, record: WorkspaceRecord) -> None:
        owner = record.inbox_id or self._primary_inbox_id
        if self._settle is not None and owner is not None:
            self._settle(record.work_key, owner, lambda: self._merged_prs(record))

    def _merged_prs(self, record: WorkspaceRecord) -> list[MergedPR]:
        workdir = Path(record.workdir)
        cwd = workdir if workdir.is_dir() else Path(record.repo_checkout)
        return [MergedPR(url=str(pr.get("url") or ""), head=str(pr.get("headRefOid") or ""))
                for pr in self._pr_list(record.branch, "merged", "url,headRefOid", cwd) or ()]

    def merged_at_head(self, record: WorkspaceRecord) -> bool | None:
        # Whether GitHub reports a merged PR for the branch whose head is the worktree's HEAD, so the work in this
        # worktree is what was merged. None when it cannot be told (no worktree, git or gh failed).
        workdir = Path(record.workdir)
        if not workdir.is_dir():
            return None
        head = self._runner(["git", "rev-parse", "HEAD"], workdir)
        if head.returncode != 0 or not head.stdout.strip():
            return None
        merged = self._pr_list(record.branch, "merged", "number,headRefOid", workdir)
        if merged is None:
            return None
        return any(pr.get("headRefOid") == head.stdout.strip() for pr in merged)

    def _in_use(
        self, work_key: str, owner: str | None, storage_key: str, usage: Callable[[str], list[str]] | None = None,
    ) -> str | None:
        # Gate 0: no active or suspended session, child included, still references work_key.
        if self._session_store is not None:
            active_refs = self._session_store.count_active_by_work_key(work_key, owner)
            if active_refs > 0:
                list_fn = getattr(self._session_store, "list_active_by_work_key", None)
                occupying = cast(list[str], list_fn(work_key, owner)) if callable(list_fn) else []
                suffix = f" ({', '.join(occupying)})" if occupying else f" ({active_refs} active)"
                return f"Skipped reclaim for '{work_key}': active/suspended session(s) still referencing worktree{suffix}"
        return self._usage_gate(work_key, storage_key, usage)

    def _usage_gate(
        self, work_key: str, storage_key: str, usage: Callable[[str], list[str]] | None = None,
    ) -> str | None:
        # Gate 1: no reviewer, queued event, open Run or unfinished delivery still needs the worktree.
        reader = usage or self._usage
        if reader is not None:
            blockers = reader(work_key)
            if storage_key != work_key:
                blockers = [*blockers, *reader(storage_key)]
            if blockers:
                return f"Skipped reclaim for '{work_key}': still in use: {'; '.join(blockers)}"
        return None

    def _refusal(
        self, work_key: str, branch: str, repo_checkout: str, workdir: Path, owner: str | None, storage_key: str,
        abandoned_head: str | None = None,
    ) -> str | None:
        in_use = self._in_use(work_key, owner, storage_key)
        if in_use is not None:
            return in_use

        if not workdir.name.startswith("hb-"):
            return f"Refused reclaim for '{workdir}': directory name lacks 'hb-' prefix"

        cwd = workdir if workdir.is_dir() else Path(repo_checkout)
        # Gate 2: GitHub confirms there is no open PR for this branch.
        open_prs = self._pr_list(branch, "open", "number", cwd)
        if open_prs is None:
            return f"Skipped reclaim for '{workdir}': could not check for open PRs on '{branch}'"
        if open_prs:
            return f"Skipped reclaim for '{workdir}': branch '{branch}' has open PR(s)"

        if workdir.is_dir():
            # Gate 3: nothing staged, unstaged or untracked.
            status_res = self._runner(["git", "status", "--porcelain", "--untracked-files=all"], workdir)
            if status_res.returncode != 0 or status_res.stdout.strip():
                return f"Skipped reclaim for '{workdir}': uncommitted changes present"

            if abandoned_head:
                # An abandoned delivery lets only the HEAD it was abandoned at go; a later commit is new work.
                head = self._runner(["git", "rev-parse", "HEAD"], workdir).stdout.strip()
                if head != abandoned_head:
                    return (f"Skipped reclaim for '{workdir}': HEAD {head[:12] or 'unknown'} is not the HEAD "
                            f"{abandoned_head[:12]} its delivery was abandoned at")
                return None

            # Gate 4: every commit of this worktree is on a remote, or its PR was squash-merged at exactly this head.
            unpushed = self._runner(["git", "log", "HEAD", "--not", "--remotes", "--oneline"], workdir)
            if unpushed.returncode != 0:
                return f"Skipped reclaim for '{workdir}': could not list unpushed commits"
            if unpushed.stdout.strip() and not self._squash_merged(branch, workdir):
                return f"Skipped reclaim for '{workdir}': unpushed commits present"
        return None

    def _pr_list(self, branch: str, state: str, fields: str, cwd: Path) -> list[dict[str, object]] | None:
        res = self._runner(["gh", "pr", "list", "--head", branch, "--state", state, "--json", fields], cwd)
        if res.returncode != 0:
            return None
        if not res.stdout.strip():
            return []
        try:
            rows: object = json.loads(res.stdout)
        except json.JSONDecodeError:
            return None
        if not isinstance(rows, list):
            return None
        return [cast(dict[str, object], r) for r in cast(list[object], rows) if isinstance(r, dict)]

    def _squash_merged(self, branch: str, workdir: Path) -> bool:
        # A squash merge leaves the branch's own commits off every remote; the evidence is a merged PR whose head is
        # this worktree's HEAD and whose merge commit a remote branch contains.
        head = self._runner(["git", "rev-parse", "HEAD"], workdir)
        if head.returncode != 0 or not head.stdout.strip():
            return False
        merged = self._pr_list(branch, "merged", "number,headRefOid,mergeCommit", workdir) or []
        for pr in merged:
            commit = pr.get("mergeCommit")
            oid = cast(dict[str, object], commit).get("oid") if isinstance(commit, dict) else None
            if pr.get("headRefOid") != head.stdout.strip() or not isinstance(oid, str) or not oid:
                continue
            if self._on_remote(oid, workdir):
                return True
        return False

    def _on_remote(self, oid: str, workdir: Path) -> bool:
        def contains() -> bool:
            res = self._runner(["git", "branch", "-r", "--contains", oid], workdir)
            return res.returncode == 0 and bool(res.stdout.strip())

        if contains():
            return True
        self._runner(["git", "fetch", "--quiet", "--all"], workdir)
        return contains()

    def _resolve_base_commit(self, primary: Path) -> str:
        res = self._runner(["git", "rev-parse", "origin/HEAD"], primary)
        if res.returncode == 0 and res.stdout.strip():
            return res.stdout.strip()
        fallback = self._runner(["git", "rev-parse", "HEAD"], primary)
        if fallback.returncode == 0 and fallback.stdout.strip():
            return fallback.stdout.strip()
        return "HEAD"

    def _create_via_orca(
        self,
        *,
        primary: Path,
        dir_name: str,
        base_commit: str,
        branch_name: str,
    ) -> tuple[str, Path]:
        cmd = [
            "orca",
            "worktree",
            "create",
            "--repo",
            f"path:{primary}",
            "--name",
            dir_name,
            "--base-branch",
            base_commit,
            "--branch",
            branch_name,
            "--no-parent",
            "--setup",
            "skip",
            "--json",
        ]
        res = self._runner(cmd, primary)
        if res.returncode != 0:
            raise RuntimeError(f"orca worktree create failed: {res.stderr.strip()}")
        try:
            worktree = json.loads(res.stdout)["result"]["worktree"]
            ref, path = worktree["branch"], worktree["path"]
        except (ValueError, KeyError, TypeError) as exc:
            raise RuntimeError("Invalid Orca worktree creation receipt") from exc
        if not isinstance(ref, str) or not isinstance(path, str) or not Path(path).is_absolute():
            raise RuntimeError("Invalid branch or path in Orca worktree creation receipt")
        branch = ref.removeprefix("refs/heads/")
        if not re.fullmatch(re.escape(branch_name) + r"(?:-\d+)?", branch):
            raise RuntimeError(f"Orca returned unrelated branch {branch!r} for {branch_name!r}")
        return branch, Path(path).resolve()

    def _create_via_git(
        self,
        *,
        primary: Path,
        expected_workdir: Path,
        base_commit: str,
        branch_name: str,
    ) -> None:
        cmd = ["git", "worktree", "add", "-b", branch_name, str(expected_workdir), base_commit]
        res = self._runner(cmd, primary)
        if res.returncode != 0:
            raise RuntimeError(f"git worktree add failed: {res.stderr.strip()}")

    def _registered_worktrees(self, primary: Path) -> dict[str, list[Path]]:
        result = self._runner(["git", "worktree", "list", "--porcelain", "-z"], primary)
        if result.returncode != 0:
            raise RuntimeError(f"Cannot list worktrees in {primary}: {result.stderr.strip()}")
        branches: dict[str, list[Path]] = {}
        for record in result.stdout.split("\0\0"):
            fields = dict(field.split(" ", 1) for field in record.split("\0") if " " in field)
            ref = fields.get("branch", "")
            if ref.startswith("refs/heads/") and "worktree" in fields:
                branches.setdefault(ref.removeprefix("refs/heads/"), []).append(Path(fields["worktree"]))
        return branches

    @staticmethod
    def _worktree_path(branches: dict[str, list[Path]], primary: Path, branch: str) -> Path:
        paths = branches.get(branch, [])
        if len(paths) == 1:
            path = paths[0].resolve()
            if path != primary and (path / ".git").is_file():
                return path
        raise RuntimeError(f"Expected one local linked worktree for {branch!r} in {primary}, found {paths}")

    def _alert(
        self,
        outbox: OutboxPort | None,
        inbox_id: str | None,
        message: str,
    ) -> None:
        if outbox is not None and inbox_id:
            outbox.enqueue(inbox_id, message, metadata={"kind": "reclaim_alert"})


_TRANSIENT_SQLITE_ERRORS = {sqlite3.SQLITE_BUSY, sqlite3.SQLITE_LOCKED}


class _ClaimHeartbeat:
    # Keeps a reclaim claim fresh while a slow removal runs, so no caller treats a live
    # claim as stale and removes the same path concurrently.
    def __init__(
        self,
        store: SQLiteWorkspaceStore,
        work_key: str,
        claim: str,
        *,
        interval_seconds: float,
    ) -> None:
        self._store = store
        self._work_key = work_key
        self._claim = claim
        self._interval = interval_seconds
        self._stopped = threading.Event()
        self._thread = threading.Thread(target=self._run, daemon=True)
        self._thread.start()

    def _run(self) -> None:
        delay = self._interval
        while not self._stopped.wait(delay):
            try:
                renewed = self._store.renew_reclaim(self._work_key, claim=self._claim)
            except sqlite3.OperationalError as exc:
                # A transient lock must not end the heartbeat; retry soon, well inside
                # the stale window, so the live claim is not taken over.
                if getattr(exc, "sqlite_errorcode", None) not in _TRANSIENT_SQLITE_ERRORS:
                    raise
                delay = self._interval / 4
                continue
            if renewed is None:
                return
            self._claim = renewed
            delay = self._interval

    def stop(self) -> str:
        self._stopped.set()
        self._thread.join()
        return self._claim
