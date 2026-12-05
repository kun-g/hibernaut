from __future__ import annotations

from dataclasses import dataclass
from typing import Literal, TypeAlias, cast

from agent_runtime.adapters.storage_sqlite.db import SQLiteDatabase
from agent_runtime.core.models import utc_now_iso

NodeWorkspaceStatus: TypeAlias = Literal["active", "pending", "reclaimed"]

_COLUMNS = ("owner_scope, work_key, project_key, runner_id, status, cause, result, kept_ref, attempts, created_at, "
            "updated_at, routed_work_key, merged_head")


@dataclass(frozen=True, slots=True)
class NodeWorkspaceRecord:
    owner_scope: str
    work_key: str
    project_key: str
    runner_id: str
    status: NodeWorkspaceStatus
    # Why it is to go (who abandoned, stopped or closed the task), and what the last attempt said.
    cause: str
    result: str
    kept_ref: str
    attempts: int
    created_at: str
    updated_at: str
    routed_work_key: str | None = None
    # NULL requests leftovers, an empty string requests the merge gates without a vouched-for HEAD.
    merged_head: str | None = None


class SQLiteNodeWorkspaceStore:
    # work_key is the workspaces-table key the SDE sends the node, owner_scope the task's inbox ("-" without one).
    def __init__(self, db: SQLiteDatabase) -> None:
        self._db = db

    @staticmethod
    def _record(row: object) -> NodeWorkspaceRecord:
        r = cast(dict[str, object], row)
        return NodeWorkspaceRecord(
            owner_scope=str(r["owner_scope"]), work_key=str(r["work_key"]), project_key=str(r["project_key"]),
            runner_id=str(r["runner_id"]), status=cast(NodeWorkspaceStatus, str(r["status"])), cause=str(r["cause"]),
            result=str(r["result"]), kept_ref=str(r["kept_ref"]), attempts=int(str(r["attempts"])),
            merged_head=cast(str | None, r["merged_head"]), routed_work_key=cast(str | None, r["routed_work_key"]),
            created_at=str(r["created_at"]), updated_at=str(r["updated_at"]),
        )

    def note(self, *, owner_scope: str, work_key: str, project_key: str, runner_id: str = "",
             routed_work_key: str | None = None) -> bool:
        # A development turn is waiting for a node or has just been assigned one.
        now = utc_now_iso()
        with self._db.transaction() as conn:
            changed = conn.execute(
                f"""
                INSERT INTO node_workspaces ({_COLUMNS})
                VALUES (?, ?, ?, ?, 'active', '', '', '', 0, ?, ?, ?, NULL)
                ON CONFLICT(owner_scope, work_key) DO UPDATE SET
                    project_key = excluded.project_key, routed_work_key = excluded.routed_work_key,
                    runner_id = CASE WHEN excluded.runner_id <> '' THEN excluded.runner_id ELSE runner_id END,
                    status = 'active', merged_head = NULL, cause = '', kept_ref = '', result = '', attempts = 0, updated_at = excluded.updated_at
                WHERE excluded.routed_work_key IS NULL OR node_workspaces.status <> 'pending'
                """,
                (owner_scope, work_key, project_key, runner_id, now, now, routed_work_key),
            )
            return changed.rowcount == 1

    def restore(self, *, owner_scope: str, work_key: str, project_key: str, runner_id: str, routed_work_key: str) -> None:
        # Nodes from before the hub ledger already advertise their write keys on hello. Only backfill missing rows.
        with self._db.transaction() as conn:
            if self.get(owner_scope, work_key) is not None:
                return
            self.note(owner_scope=owner_scope, work_key=work_key, project_key=project_key, runner_id=runner_id,
                      routed_work_key=routed_work_key)
            statuses = {r["status"] for r in conn.execute("SELECT status FROM sessions WHERE inbox_id=? AND work_key=?",
                                                          (owner_scope, routed_work_key))}
            if statuses and statuses <= {"closed"}:
                self.request(work_key, owner_scope=owner_scope, cause="task closed before node reconnected")

    def request(self, work_key: str, *, owner_scope: str | None, cause: str) -> int:
        # The task ended: its worktree on a node is to be reclaimed. Returns how many rows were waiting for that.
        scope = "" if owner_scope is None else " AND owner_scope = ?"
        params: tuple[str, ...] = (cause, utc_now_iso(), work_key) + (() if owner_scope is None else (owner_scope,))
        with self._db.transaction() as conn:
            cur = conn.execute(
                "UPDATE node_workspaces SET status = 'pending', cause = CASE WHEN status='active' THEN ? ELSE cause END, "
                "updated_at = CASE WHEN status='active' THEN ? ELSE updated_at END "
                # A merge already owns the reclaim, even without a vouched-for HEAD (empty string).
                f"WHERE work_key = ? AND merged_head IS NULL AND status IN ('active', 'pending'){scope}",
                params,
            )
            return cur.rowcount

    def request_merged(self, *, owner_scope: str, work_key: str, project_key: str, runner_id: str,
                       merged_head: str | None) -> NodeWorkspaceRecord:
        with self._db.transaction() as conn:
            if self.get(owner_scope, work_key) is None:
                # Sessions started before the workspace ledger still know their node.
                self.note(owner_scope=owner_scope, work_key=work_key, project_key=project_key, runner_id=runner_id)
            conn.execute("UPDATE node_workspaces SET status='pending', cause='PR merged', merged_head=?, updated_at=?, "
                         "runner_id=CASE WHEN runner_id='' THEN ? ELSE runner_id END "
                         "WHERE owner_scope=? AND work_key=? AND status <> 'reclaimed' AND merged_head IS NULL",
                         (merged_head or "", utc_now_iso(), runner_id, owner_scope, work_key))
            row = self.get(owner_scope, work_key)
            assert row is not None
            return row

    def settle(
        self, record: NodeWorkspaceRecord, *, reclaimed: bool, result: str, runner_id: str = "", kept_ref: str = "",
    ) -> bool:
        # Only while the row is as it was read: a turn that went to the node meanwhile made it active again.
        status = "reclaimed" if reclaimed else record.status
        with self._db.transaction() as conn:
            cur = conn.execute(
                """
                UPDATE node_workspaces
                SET status = ?, result = ?, attempts = attempts + 1, updated_at = ?,
                    runner_id = CASE WHEN ? <> '' THEN ? ELSE runner_id END,
                    kept_ref = CASE WHEN ? <> '' THEN ? ELSE kept_ref END
                WHERE owner_scope = ? AND work_key = ? AND status = ? AND updated_at = ?
                """,
                (status, result, utc_now_iso(), runner_id, runner_id, kept_ref, kept_ref, record.owner_scope,
                 record.work_key, record.status, record.updated_at),
            )
            return cur.rowcount == 1

    def get(self, owner_scope: str, work_key: str) -> NodeWorkspaceRecord | None:
        row = self._db.fetchone(f"SELECT {_COLUMNS} FROM node_workspaces WHERE owner_scope = ? AND work_key = ?",
                                (owner_scope, work_key))
        return self._record(row) if row is not None else None

    def pending(self) -> list[NodeWorkspaceRecord]:
        rows = self._db.fetchall(f"SELECT {_COLUMNS} FROM node_workspaces WHERE status = 'pending' ORDER BY updated_at")
        return [self._record(r) for r in rows]

    def unreclaimed(self) -> list[NodeWorkspaceRecord]:
        rows = self._db.fetchall(
            f"SELECT {_COLUMNS} FROM node_workspaces WHERE status <> 'reclaimed' ORDER BY created_at, work_key")
        return [self._record(r) for r in rows]

    def all(self) -> list[NodeWorkspaceRecord]:
        rows = self._db.fetchall(f"SELECT {_COLUMNS} FROM node_workspaces ORDER BY created_at, work_key")
        return [self._record(r) for r in rows]
