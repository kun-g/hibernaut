from __future__ import annotations

import json
import sqlite3
import threading
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any
from collections.abc import Mapping, Sequence

from runner.protocol import PINNED_RUNNER_KEY, RETURN_BUNDLE_KEY, RunRequest, RunnerCapabilities, utc_now_iso


class NodeAffinityOfflineError(RuntimeError):
    def __init__(self, runner_id: str, work_key: str, *, online: bool = False, busy: bool = False) -> None:
        super().__init__(f"affinity runner {runner_id!r} for work_key {work_key!r} is offline")
        self.runner_id = runner_id
        self.work_key = work_key
        # Also raised for a bound node that is online: one that just refused for lack of a slot (busy), or one that
        # no longer serves the run at all (neither).
        self.online = online
        self.busy = busy


class NoEligibleRunnerError(RuntimeError):
    def __init__(self, message: str, *, offline: Sequence[str] = (), busy: Sequence[str] = ()) -> None:
        super().__init__(message)
        # The known nodes that could take the run: those that are away, and those online without a free slot.
        self.offline = tuple(offline)
        self.busy = tuple(busy)


class AffinityBusyError(NoEligibleRunnerError):
    # The workspace is bound to a node that is online but has no free slot: the run waits for that node only.
    pass


class WorkspaceAffinityStore:
    def __init__(self, db_path: Path) -> None:
        self._db_path = db_path
        self._db_path.parent.mkdir(parents=True, exist_ok=True)
        self._lock = threading.RLock()
        self._conn = sqlite3.connect(str(self._db_path), check_same_thread=False)
        self._conn.execute("PRAGMA journal_mode=WAL")
        self._conn.execute("PRAGMA busy_timeout=5000")
        self._conn.execute(
            """
            CREATE TABLE IF NOT EXISTS workspace_affinity (
                namespace TEXT NOT NULL,
                project_key TEXT NOT NULL,
                owner_scope TEXT NOT NULL,
                work_key TEXT NOT NULL,
                runner_id TEXT NOT NULL,
                updated_at TEXT NOT NULL,
                PRIMARY KEY (namespace, project_key, owner_scope, work_key)
            )
            """
        )
        self._conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_affinity_runner ON workspace_affinity(runner_id)"
        )
        self._conn.execute(
            "CREATE TABLE IF NOT EXISTS run_notice_routes (run_id TEXT PRIMARY KEY, runner_id TEXT NOT NULL, "
            "owner_scope TEXT NOT NULL, context TEXT NOT NULL)"
        )
        # What each node last offered, so a hub that restarts while a node is away can still name it.
        self._conn.execute(
            "CREATE TABLE IF NOT EXISTS node_capabilities (runner_id TEXT PRIMARY KEY, capabilities TEXT NOT NULL, "
            "updated_at TEXT NOT NULL)"
        )
        self._conn.commit()

    def remember_node(self, caps: RunnerCapabilities) -> None:
        with self._lock, self._conn:
            self._conn.execute("INSERT OR REPLACE INTO node_capabilities VALUES (?, ?, ?)",
                               (caps.runner_id, json.dumps(caps.to_dict()), utc_now_iso()))

    def known_nodes(self) -> list[RunnerCapabilities]:
        with self._lock:
            rows = self._conn.execute("SELECT capabilities FROM node_capabilities ORDER BY runner_id").fetchall()
        known: list[RunnerCapabilities] = []
        for (raw,) in rows:
            try:
                known.append(RunnerCapabilities.from_dict(json.loads(raw)))
            except (ValueError, KeyError, TypeError):
                continue
        return known

    def close(self) -> None:
        with self._lock:
            self._conn.close()

    def record_notice_route(self, req: RunRequest, runner_id: str) -> None:
        context = req.metadata.get("notice_context")
        if req.autonomous and isinstance(context, dict):
            with self._lock, self._conn:
                self._conn.execute("INSERT OR REPLACE INTO run_notice_routes VALUES (?, ?, ?, ?)",
                                   (req.run_id, runner_id, req.owner_scope, json.dumps(context)))

    def notice_route(self, runner_id: str, run_id: str) -> tuple[str, dict[str, Any]] | None:
        with self._lock:
            row = self._conn.execute("SELECT owner_scope, context FROM run_notice_routes WHERE runner_id=? AND run_id=?",
                                     (runner_id, run_id)).fetchone()
        return (str(row[0]), json.loads(row[1])) if row else None

    def bind(
        self,
        *,
        namespace: str,
        project_key: str,
        owner_scope: str,
        work_key: str,
        runner_id: str,
    ) -> None:
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            self._conn.execute(
                """
                INSERT INTO workspace_affinity (namespace, project_key, owner_scope, work_key, runner_id, updated_at)
                VALUES (?, ?, ?, ?, ?, ?)
                ON CONFLICT(namespace, project_key, owner_scope, work_key)
                DO UPDATE SET runner_id = excluded.runner_id, updated_at = excluded.updated_at
                """,
                (namespace, project_key, owner_scope, work_key, runner_id, utc_now_iso()),
            )
            self._conn.commit()

    def lookup(
        self,
        *,
        namespace: str,
        project_key: str,
        owner_scope: str,
        work_key: str,
    ) -> str | None:
        with self._lock:
            row = self._conn.execute(
                """
                SELECT runner_id FROM workspace_affinity
                WHERE namespace = ? AND project_key = ? AND owner_scope = ? AND work_key = ?
                """,
                (namespace, project_key, owner_scope, work_key),
            ).fetchone()
        return str(row[0]) if row is not None else None

    def unbind(
        self,
        *,
        namespace: str,
        project_key: str,
        owner_scope: str,
        work_key: str,
        runner_id: str | None = None,
    ) -> None:
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            self._conn.execute(
                """
                DELETE FROM workspace_affinity
                WHERE namespace = ? AND project_key = ? AND owner_scope = ? AND work_key = ? AND (? IS NULL OR runner_id = ?)
                """,
                (namespace, project_key, owner_scope, work_key, runner_id, runner_id),
            )
            self._conn.commit()

    def reconcile_runner(
        self,
        runner_id: str,
        ready_work_keys: Sequence[Mapping[str, str]],
    ) -> None:
        reported: set[tuple[str, str, str, str]] = {
            (
                str(item["namespace"]),
                str(item["project_key"]),
                str(item["owner_scope"]),
                str(item["work_key"]),
            )
            for item in ready_work_keys
        }
        now = utc_now_iso()
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            existing_rows = self._conn.execute(
                "SELECT namespace, project_key, owner_scope, work_key FROM workspace_affinity WHERE runner_id = ?",
                (runner_id,),
            ).fetchall()
            existing = {(r[0], r[1], r[2], r[3]) for r in existing_rows}
            for stale in existing - reported:
                self._conn.execute(
                    """
                    DELETE FROM workspace_affinity
                    WHERE namespace = ? AND project_key = ? AND owner_scope = ? AND work_key = ? AND runner_id = ?
                    """,
                    (*stale, runner_id),
                )
            for key in reported:
                self._conn.execute(
                    """
                    INSERT INTO workspace_affinity (namespace, project_key, owner_scope, work_key, runner_id, updated_at)
                    VALUES (?, ?, ?, ?, ?, ?)
                    ON CONFLICT(namespace, project_key, owner_scope, work_key)
                    DO UPDATE SET runner_id = excluded.runner_id, updated_at = excluded.updated_at
                    """,
                    (*key, runner_id, now),
                )
            self._conn.commit()


@dataclass(slots=True)
class NodeRecord:
    runner_id: str
    conn_epoch: int
    capabilities: RunnerCapabilities
    reserved_slots: int = 0
    last_seen_mono: float = 0.0
    online: bool = True

    @property
    def effective_available(self) -> int:
        used = max(self.capabilities.slots.active_runs, self.reserved_slots)
        return max(0, self.capabilities.slots.max_concurrent - used)


class NodeRegistry:
    def __init__(self) -> None:
        self._lock = threading.RLock()
        self._nodes: dict[str, NodeRecord] = {}
        self._epochs: dict[str, int] = {}

    def next_epoch(self, runner_id: str) -> int:
        with self._lock:
            nxt = self._epochs.get(runner_id, 0) + 1
            self._epochs[runner_id] = nxt
            return nxt

    def register(self, runner_id: str, conn_epoch: int, caps: RunnerCapabilities) -> None:
        with self._lock:
            self._nodes[runner_id] = NodeRecord(
                runner_id=runner_id,
                conn_epoch=conn_epoch,
                capabilities=caps,
                reserved_slots=caps.slots.active_runs,
                last_seen_mono=time.monotonic(),
                online=True,
            )

    def calibrate_heartbeat(self, runner_id: str, conn_epoch: int, caps: RunnerCapabilities, *,
                            reconcile_slots: bool = True) -> bool:
        with self._lock:
            rec = self._nodes.get(runner_id)
            if rec is None or rec.conn_epoch != conn_epoch:
                return False
            rec.capabilities = caps
            if reconcile_slots:
                rec.reserved_slots = caps.slots.active_runs
            rec.last_seen_mono = time.monotonic()
            rec.online = True
            return True

    def mark_offline(self, runner_id: str, conn_epoch: int) -> bool:
        with self._lock:
            rec = self._nodes.get(runner_id)
            if rec is None or rec.conn_epoch != conn_epoch:
                return False
            rec.online = False
            rec.reserved_slots = 0
            return True

    def sweep_stale(self, *, stale_after_seconds: float) -> list[str]:
        now = time.monotonic()
        offlined: list[str] = []
        with self._lock:
            for rec in self._nodes.values():
                if rec.online and (now - rec.last_seen_mono) >= stale_after_seconds:
                    rec.online = False
                    rec.reserved_slots = 0
                    offlined.append(rec.runner_id)
        return offlined

    def remember(self, caps: RunnerCapabilities) -> None:
        # A node seen before this hub started, offline until it connects.
        with self._lock:
            self._nodes.setdefault(caps.runner_id, NodeRecord(runner_id=caps.runner_id, conn_epoch=0,
                                                              capabilities=caps, online=False))

    def get(self, runner_id: str) -> NodeRecord | None:
        with self._lock:
            return self._nodes.get(runner_id)

    def list_all(self) -> list[NodeRecord]:
        with self._lock:
            return list(self._nodes.values())

    def list_online(self) -> list[NodeRecord]:
        with self._lock:
            return [r for r in self._nodes.values() if r.online]

    def reserve_slot(self, runner_id: str) -> bool:
        with self._lock:
            rec = self._nodes.get(runner_id)
            if rec is None or not rec.online:
                return False
            if rec.effective_available <= 0:
                return False
            rec.reserved_slots += 1
            return True

    def release_slot(self, runner_id: str) -> None:
        with self._lock:
            rec = self._nodes.get(runner_id)
            if rec is not None and rec.reserved_slots > 0:
                rec.reserved_slots -= 1


class RunnerRouter:
    def __init__(self, registry: NodeRegistry, affinity: WorkspaceAffinityStore) -> None:
        self._registry = registry
        self._affinity = affinity

    def select_node(self, req: RunRequest, *, exclude: set[str] | None = None) -> str:
        excluded = exclude or set()
        pinned = req.metadata.get(PINNED_RUNNER_KEY)
        if isinstance(pinned, str):
            rec = self._registry.get(pinned)
            if rec is not None and rec.online and pinned not in excluded and self._matches(rec, req) and (
                rec.effective_available > 0
            ):
                return pinned
            online = rec is not None and rec.online
            # Online but unable to take it at all (reconfigured) is neither: no wait would help.
            busy = online and rec is not None and self._matches(rec, req)
            raise NoEligibleRunnerError(f"run is pinned to runner {pinned!r}, which cannot take it now",
                                        offline=() if online else (pinned,), busy=(pinned,) if busy else ())
        bound = self._affinity.lookup(
            namespace=req.namespace,
            project_key=req.project_key,
            owner_scope=req.owner_scope,
            work_key=req.work_key,
        )
        if bound is not None and not (req.autonomous and req.readonly and req.remote_readonly_ok):
            rec = self._registry.get(bound)
            if rec is not None and rec.online and bound not in excluded and self._matches(rec, req):
                if rec.effective_available > 0:
                    return bound
                raise AffinityBusyError(f"affinity runner {bound!r} has no available slots", busy=(bound,))
            # 2A: Write tasks (and local-dependent readonly tasks) strictly wait for their affinity node.
            if not (req.readonly and req.remote_readonly_ok):
                online = rec is not None and rec.online
                raise NodeAffinityOfflineError(bound, req.work_key, online=online,
                                               busy=online and rec is not None and self._matches(rec, req))

        candidates = [
            rec
            for rec in self._registry.list_online()
            if rec.runner_id not in excluded and self._matches(rec, req) and rec.effective_available > 0
        ]
        if not candidates:
            # Excluded ones included: a node that just refused for lack of a slot is the one to wait for.
            able = [rec for rec in self._registry.list_all() if self._matches(rec, req)]
            raise NoEligibleRunnerError(
                f"no online runner matches project={req.project_key!r} executor={req.executor_id!r} interactive={req.interactive}",
                offline=[rec.runner_id for rec in able if not rec.online],
                busy=[rec.runner_id for rec in able if rec.online],
            )
        candidates.sort(key=lambda r: (-r.effective_available, r.runner_id))
        return candidates[0].runner_id

    @staticmethod
    def _matches(rec: NodeRecord, req: RunRequest) -> bool:
        caps = rec.capabilities
        if req.namespace not in caps.namespaces:
            return False
        if req.project_key not in caps.projects:
            return False
        executor = next((e for e in caps.executors if e.executor_id == req.executor_id), None)
        if executor is None:
            return False
        if req.interactive and (caps.interactive_surface != "orca" or executor.interactive_surface != "orca"):
            return False
        if req.authorize_tools and not executor.tool_authorization:
            return False
        if req.autonomous != executor.autonomous:
            return False
        if req.metadata.get(RETURN_BUNDLE_KEY) and not caps.returns_bundle:
            return False
        return True
