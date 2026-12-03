from __future__ import annotations

import json
from typing import Any, cast

from agent_runtime.adapters.storage_sqlite.db import SQLiteDatabase
from agent_runtime.core.models import utc_now_iso


class SQLiteDeliveryStore:
    def __init__(self, db: SQLiteDatabase) -> None:
        self._db = db

    def get(self, work_key: str) -> dict[str, Any] | None:
        row = self._db.fetchone("SELECT record_json FROM deliveries WHERE work_key = ?", (work_key,))
        if row is None:
            return None
        data: object = json.loads(str(row["record_json"]))
        return cast(dict[str, Any], data) if isinstance(data, dict) else None

    def merged(self) -> list[tuple[str, dict[str, Any]]]:
        # (work_key, record) of every delivery whose PR was merged, for evidence that a task is already done.
        rows = self._db.fetchall("SELECT work_key, record_json FROM deliveries WHERE state = 'merged' ORDER BY work_key")
        out: list[tuple[str, dict[str, Any]]] = []
        for row in rows:
            data: object = json.loads(str(row["record_json"]))
            if isinstance(data, dict):
                out.append((str(row["work_key"]), cast(dict[str, Any], data)))
        return out

    def in_state(self, state: str, since: str = "") -> list[tuple[str, dict[str, Any]]]:
        # (work_key, record) of the deliveries in this state, last changed at or after since, newest first.
        rows = self._db.fetchall(
            "SELECT work_key, record_json FROM deliveries WHERE state = ? AND updated_at >= ? "
            "ORDER BY updated_at DESC, work_key", (state, since),
        )
        out: list[tuple[str, dict[str, Any]]] = []
        for row in rows:
            data: object = json.loads(str(row["record_json"]))
            if isinstance(data, dict):
                out.append((str(row["work_key"]), cast(dict[str, Any], data)))
        return out

    def merged_as(self, sha: str) -> str | None:
        # The work_key of the one delivery whose PR was merged as this commit; None for none or more than one.
        if not sha:
            return None
        rows = self._db.fetchall(
            "SELECT work_key FROM deliveries WHERE state = 'merged' AND merge_sha = ? LIMIT 2", (sha,)
        )
        return str(rows[0]["work_key"]) if len(rows) == 1 else None

    def pr_wait(self, repo: str, number: int, branch: str, head: str) -> dict[str, Any] | None:
        rows = self._db.fetchall(
            "SELECT record_json FROM deliveries WHERE json_extract(record_json, '$.wait_repo') = ? "
            "AND json_extract(record_json, '$.wait_repo') <> '' AND (json_extract(record_json, '$.pr_number') = ? "
            "OR (json_extract(record_json, '$.pr_number') = 0 AND json_extract(record_json, '$.branch') = ? "
            "AND json_extract(record_json, '$.pushed_sha') = ?)) LIMIT 2",
            (repo.lower(), number, branch, head),
        )
        if not rows:
            return None
        # An ambiguous PR must never wake a different task.
        return json.loads(rows[0]["record_json"]) if len(rows) == 1 else {}

    def save(self, work_key: str, record: dict[str, Any]) -> None:
        now = utc_now_iso()
        with self._db.transaction() as conn:
            conn.execute(
                """
                INSERT INTO deliveries (work_key, state, pr_url, version, merge_sha, record_json, created_at, updated_at)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(work_key) DO UPDATE SET
                    state = excluded.state,
                    pr_url = excluded.pr_url,
                    version = excluded.version,
                    merge_sha = excluded.merge_sha,
                    record_json = excluded.record_json,
                    updated_at = excluded.updated_at
                """,
                (
                    work_key,
                    str(record.get("state", "local")),
                    str(record.get("pr_url", "")),
                    str(record.get("version", "")),
                    str(record.get("merge_sha", "")),
                    json.dumps(record, ensure_ascii=False),
                    now,
                    now,
                ),
            )
