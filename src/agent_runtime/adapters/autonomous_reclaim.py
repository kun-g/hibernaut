from __future__ import annotations

import json
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path

from agent_runtime.adapters.storage_sqlite.db import SQLiteDatabase
from agent_runtime.adapters.storage_sqlite.workspaces import SQLiteWorkspaceStore
from runner.protocol import ReclaimRequest, ReclaimResult
from runner.worktree import GitWorktreeBackend, OrcaWorktreeBackend, WorktreeBackend, reclaim_worktree, worktree_present


@dataclass(frozen=True)
class _Project:
    checkout: Path
    backend: WorktreeBackend
    storage_key: Callable[[str, str], str]
    remote: str


class ManagedNodeWorkspaces:
    def __init__(self, db: SQLiteDatabase) -> None:
        self._db = db
        self._workspaces = SQLiteWorkspaceStore(db)
        self._projects: dict[str, _Project] = {}

    def register(self, name: str, *, checkout: Path, backend: str,
                 storage_key: Callable[[str, str], str], remote: str) -> None:
        self._projects[name] = _Project(checkout.resolve(), OrcaWorktreeBackend() if backend == "orca"
                                        else GitWorktreeBackend(), storage_key, remote)

    def reclaim(self, req: ReclaimRequest, registered: bool) -> ReclaimResult:
        project = self._projects.get(req.project_key)
        if req.namespace != "hb" or project is None:
            return ReclaimResult(reclaimed=False, status="blocked", reason="unknown namespace or project")
        key = project.storage_key(req.owner_scope, req.work_key)
        record = self._workspaces.get(key)
        identity = (req.project_key, req.owner_scope, key)
        # An RPC can disconnect after removal. Replay the saved bundle even across a process restart.
        if record is None:
            receipt = self._db.fetchone("SELECT workdir,result FROM node_reclaim_receipts WHERE project_key=? "
                                        "AND owner_scope=? AND work_key=?", identity)
            if receipt:
                if worktree_present(Path(receipt["workdir"])):
                    return ReclaimResult(reclaimed=False, status="blocked", reason="recorded directory still present")
                return ReclaimResult.from_dict(json.loads(receipt["result"]))
            return ReclaimResult(reclaimed=False, status="not_found", reason="no managed workspace recorded")
        path = Path(record.workdir)
        if (not registered or project.checkout in path.parents or record.inbox_id != req.owner_scope or Path(record.repo_checkout) != project.checkout
                or not path.name.startswith("hb-") or not record.branch.startswith("hb/")):
            return ReclaimResult(reclaimed=False, status="blocked", reason="workspace ownership mismatch")

        def save(result: ReclaimResult) -> None:
            with self._db.transaction() as conn:
                conn.execute("DELETE FROM node_reclaim_receipts WHERE project_key=? AND owner_scope=? AND work_key=?",
                             identity)
                if result.bundle:
                    conn.execute("INSERT INTO node_reclaim_receipts VALUES (?, ?, ?, ?, ?, ?)",
                                 (*identity, record.created_at, record.workdir, json.dumps(result.to_dict())))

        claim = self._workspaces.claim_for_reclaim(key, seen_updated_at=record.updated_at,
            stale_before=(datetime.now(UTC) - timedelta(minutes=10)).isoformat())
        if claim is None:
            return ReclaimResult(reclaimed=False, status="blocked", reason="workspace changed or reclaim in progress")
        try:
            result = reclaim_worktree(primary=project.checkout, workdir=path, branch=record.branch,
                                      backend=project.backend, remote=project.remote, merged_head_sha=req.merged_head_sha,
                                      keep_leftovers=req.keep_leftovers, before_remove=save)
            if result.reclaimed:
                with self._db.transaction() as conn:
                    replay = conn.execute("SELECT result FROM node_reclaim_receipts WHERE project_key=? AND owner_scope=? "
                                          "AND work_key=? AND created_at=?", (*identity, record.created_at)).fetchone()
                    if not self._workspaces.finish_reclaim(key, claim=claim):
                        return ReclaimResult(reclaimed=False, status="blocked", reason="workspace changed during reclaim")
                    if replay:
                        return ReclaimResult.from_dict(json.loads(replay["result"]))
            return result
        finally:
            self._workspaces.release_reclaim(key, claim=claim, status=record.status)
