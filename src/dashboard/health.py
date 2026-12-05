from __future__ import annotations

import math
import sqlite3
import threading
import time
from collections.abc import Callable, Generator
from contextlib import contextmanager
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from typing import Any, Literal, cast

from dashboard.config import DashboardConfig, safe_read_toml
from dashboard.snapshot import (
    as_dict,
    http_get_json,
    open_ro_sqlite,
    table_exists,
)

CheckStatus = Literal["ok", "warn", "fail", "skipped"]
HealthStatus = Literal["ok", "degraded", "unhealthy"]

_REQUIRED_HB_TABLES = ("event_inbox", "sessions", "worker_leases")
_FAILED_RUN_WINDOW = timedelta(hours=24)


@dataclass(frozen=True, slots=True)
class HealthProbes:
    clock: Callable[[], float] = time.time
    monotonic: Callable[[], float] = time.monotonic


def _check(status: CheckStatus, detail: str, **extra: Any) -> dict[str, Any]:
    return {"status": status, "detail": detail, **extra}


@dataclass
class _BusinessCounts:
    values: dict[str, int] = field(
        default_factory=lambda: {
            "failed_events": 0,
            "pending_events": 0,
            "pending_approvals": 0,
            "failed_outbox": 0,
            "failed_runs_24h": 0,
        }
    )
    warnings: list[str] = field(default_factory=lambda: [])


@contextmanager
def _report_crash(checks: dict[str, dict[str, Any]], name: str) -> Generator[None, None, None]:
    try:
        yield
    except Exception as exc:
        # Probe exceptions may contain a credential-bearing URL or raw response.
        checks[name] = _check("fail", f"check crashed: {type(exc).__name__}")


class HealthMonitor:
    def __init__(self, cfg: DashboardConfig, probes: HealthProbes | None = None) -> None:
        self._cfg = cfg
        self._probes = probes or HealthProbes()
        # Concurrent requests share one evaluation.
        self._lock = threading.Lock()
        self._cached: tuple[float, int, dict[str, Any]] | None = None
        self._unreachable_daemon: tuple[str, float] | None = None

    def check(self, *, force: bool = False) -> tuple[int, dict[str, Any]]:
        with self._lock:
            now = self._probes.monotonic()
            if not force and self._cached is not None and now - self._cached[0] < self._cfg.remote_cache_ttl:
                return self._cached[1], {**self._cached[2], "cached": True}
            try:
                code, body = self._evaluate()
            except Exception as exc:
                code = 503
                body = {
                    "status": "unhealthy",
                    "checked_at": datetime.now(UTC).isoformat(timespec="seconds"),
                    "checks": {"health": _check("fail", f"evaluation crashed: {type(exc).__name__}")},
                    "degraded": cast(dict[str, int], {}),
                    "warnings": [f"health evaluation crashed: {type(exc).__name__}"],
                }
            self._cached = (now, code, body)
            return code, {**body, "cached": False}

    def _checked_at(self) -> str:
        return datetime.fromtimestamp(self._probes.clock(), UTC).astimezone().isoformat(timespec="seconds")

    def _evaluate(self) -> tuple[int, dict[str, Any]]:
        cfg = self._cfg
        business = _BusinessCounts()
        checks: dict[str, dict[str, Any]] = {}

        with _report_crash(checks, "hb_db"):
            conn = open_ro_sqlite(cfg.hb_db_path)
            try:
                checks["hb_db"] = self._check_hb_db(conn)
                if checks["hb_db"]["status"] == "ok" and conn is not None:
                    with _report_crash(checks, "worker_leases"):
                        checks["worker_leases"] = self._check_leases(conn)
                    with _report_crash(checks, "business_counts"):
                        self._count_hb_business(conn, business)
            finally:
                if conn is not None:
                    conn.close()
        checks.setdefault("worker_leases", _check("skipped", "hibernaut.db unavailable"))
        with _report_crash(checks, "failed_runs_24h"):
            self._count_failed_runs(business)
        with _report_crash(checks, "switchboard"):
            checks["switchboard"] = self._check_switchboard(safe_read_toml(cfg.hb_config_path))
        with _report_crash(checks, "workspace_pull"):
            checks["workspace_pull"] = self._check_workspace_pull()

        warnings = [f"{name}: {c['detail']}" for name, c in checks.items() if c["status"] == "warn"]
        warnings.extend(business.warnings)
        warnings.extend(f"{k}={v}" for k, v in business.values.items() if v)

        status: HealthStatus
        if any(c["status"] == "fail" for c in checks.values()):
            status = "unhealthy"
        elif warnings:
            status = "degraded"
        else:
            status = "ok"
        body: dict[str, Any] = {
            "status": status,
            "checked_at": self._checked_at(),
            "checks": checks,
            "degraded": business.values,
            "warnings": warnings,
        }
        return (503 if status == "unhealthy" else 200), body

    def _check_hb_db(self, conn: sqlite3.Connection | None) -> dict[str, Any]:
        if conn is None:
            return _check("fail", "hibernaut.db is missing or cannot be opened read-only")
        try:
            missing = [t for t in _REQUIRED_HB_TABLES if not table_exists(conn, t)]
        except sqlite3.Error as exc:
            return _check("fail", f"hibernaut.db is unreadable: {type(exc).__name__}: {exc}")
        if missing:
            return _check("fail", f"hibernaut.db is missing tables: {', '.join(missing)}")
        return _check("ok", "hibernaut.db opens read-only with the expected tables")

    # A lease row that expired long ago is only stuck when its inbox still has work: hb leaves the row of a crashed
    # worker behind until the next acquire, so an expired lease on an idle inbox is harmless.
    def _check_leases(self, conn: sqlite3.Connection) -> dict[str, Any]:
        grace = self._cfg.lease_grace_seconds
        now = self._probes.clock()
        rows = conn.execute(
            "SELECT l.inbox_id, l.worker_id, l.expires_at, "
            "(SELECT COUNT(*) FROM event_inbox e WHERE e.inbox_id = l.inbox_id "
            "AND e.status IN ('pending', 'processing')) AS waiting "
            "FROM worker_leases l ORDER BY l.expires_at"
        ).fetchall()
        stuck: list[dict[str, Any]] = []
        active = stale_idle = 0
        for r in rows:
            expired_for = now - float(r["expires_at"])
            if expired_for <= 0:
                active += 1
            elif expired_for > grace:
                if int(r["waiting"]):
                    stuck.append(
                        {
                            "inbox_id": str(r["inbox_id"]),
                            "worker_id": str(r["worker_id"]),
                            "expired_for_s": round(expired_for),
                            "waiting_events": int(r["waiting"]),
                        }
                    )
                else:
                    stale_idle += 1
        extra: dict[str, Any] = {"grace_seconds": grace, "active": active, "stale_idle": stale_idle, "stuck": stuck}
        if stuck:
            names = ", ".join(s["inbox_id"] for s in stuck)
            return _check("fail", f"lease expired over {grace:g}s ago with work waiting: {names}", **extra)
        return _check("ok", "no expired lease holds waiting work", **extra)

    def _count_hb_business(self, conn: sqlite3.Connection, business: _BusinessCounts) -> None:
        counts = business.values
        for status, key in (("failed", "failed_events"), ("pending", "pending_events")):
            row = conn.execute("SELECT COUNT(*) FROM event_inbox WHERE status = ?", (status,)).fetchone()
            counts[key] = int(row[0])
        row = conn.execute(
            "SELECT COUNT(*) FROM sessions WHERE status = 'suspended' AND pending_request_id IS NOT NULL"
        ).fetchone()
        counts["pending_approvals"] = int(row[0])
        if table_exists(conn, "outbox"):
            row = conn.execute("SELECT COUNT(*) FROM outbox WHERE status = 'failed'").fetchone()
            counts["failed_outbox"] = int(row[0])

    def _count_failed_runs(self, business: _BusinessCounts) -> None:
        lconn = open_ro_sqlite(self._cfg.ledger_db_path)
        if lconn is None:
            business.warnings.append("ledger.db unavailable; failed runs not counted")
            return
        cutoff = datetime.fromtimestamp(self._probes.clock(), UTC) - _FAILED_RUN_WINDOW
        try:
            if not table_exists(lconn, "runs"):
                return
            rows = lconn.execute(
                "SELECT started_at FROM runs WHERE error_kind IS NOT NULL OR emit_status = 'failed' "
                "ORDER BY started_at DESC LIMIT 1000"
            ).fetchall()
        except sqlite3.Error as exc:
            business.warnings.append(f"ledger.db unreadable ({type(exc).__name__}); failed runs not counted")
            return
        finally:
            lconn.close()
        n = 0
        for r in rows:
            try:
                started = datetime.fromisoformat(str(r["started_at"]).replace("Z", "+00:00"))
            except ValueError:
                continue
            if started.tzinfo is None:
                started = started.replace(tzinfo=UTC)
            if started >= cutoff:
                n += 1
        business.values["failed_runs_24h"] = n

    def _check_switchboard(self, hb_cfg: dict[str, Any]) -> dict[str, Any]:
        sb = as_dict(hb_cfg.get("switchboard"))
        enabled = bool(sb.get("enabled", False))
        relay_mode = enabled and sb.get("mode") == "relay"
        hub = self._cfg.hub_base_url
        if not relay_mode:
            self._unreachable_daemon = None
        if not enabled and not self._cfg.hub_url_explicit:
            return _check("skipped", "switchboard disabled")
        if not hub:
            if enabled:
                return _check("fail", "switchboard is enabled but no hub URL is configured")
            return _check("skipped", "switchboard not configured")

        probe = http_get_json(f"{hub}/switchboard/healthz", 5.0)
        hub_info = {"status_code": probe["status_code"], "latency_ms": probe["latency_ms"]}
        if not probe["ok"]:
            reason = probe["error"] or f"HTTP {probe['status_code']}"
            return _check("fail", f"hub /switchboard/healthz unreachable: {reason}", hub_healthz=hub_info)
        if not relay_mode:
            return _check("ok", "hub /switchboard/healthz answered 200", hub_healthz=hub_info)

        channels = as_dict(hb_cfg.get("channels"))
        host = channels.get("host", "127.0.0.1")
        if host in ("", "0.0.0.0"):
            host = "127.0.0.1"
        elif host == "::":
            host = "[::1]"
        elif ":" in host and not host.startswith("["):
            host = f"[{host}]"
        port = channels.get("port", 8080)
        url = f"http://{host}:{port}/relay/status"
        observation = http_get_json(url, 3.0)
        grace = self._cfg.relay_grace_seconds
        relay: dict[str, Any] = {"connected": None, "grace_seconds": grace, "down_for_s": None}
        if observation["status_code"] is None:
            now = self._probes.monotonic()
            if self._unreachable_daemon is None or self._unreachable_daemon[0] != url:
                self._unreachable_daemon = (url, now)
            elapsed = now - self._unreachable_daemon[1]
            return _check("fail" if elapsed >= grace else "warn", f"daemon status unreachable for {elapsed:.0f}s",
                          hub_healthz=hub_info, relay=relay)

        self._unreachable_daemon = None
        state = as_dict(observation["body"])
        age = state.get("down_for_s")
        if observation["ok"] and "down_for_s" in state:
            if age is None:
                relay["connected"] = True
                return _check("ok", "hub answered and the relay link is connected", hub_healthz=hub_info, relay=relay)
            if (type(age) is int or (type(age) is float and math.isfinite(age))) and age >= 0:
                relay.update(connected=False, down_for_s=round(age))
                return _check("fail" if age >= grace else "warn", f"relay disconnected for {round(age)}s",
                              hub_healthz=hub_info, relay=relay)
        return _check("warn", "relay connection state unknown: daemon status unavailable or invalid",
                      hub_healthz=hub_info, relay=relay)

    def _check_workspace_pull(self) -> dict[str, Any]:
        path = self._cfg.workspace_pull_status
        if path is None:
            return _check("skipped", "workspace-pull status file not configured")
        max_age = self._cfg.workspace_pull_max_age
        try:
            stat = path.stat()
            with path.open("r", encoding="utf-8", errors="replace") as fh:
                first = fh.readline().strip()
        except OSError:
            return _check("fail", "workspace-pull status file is missing or unreadable")
        age = self._probes.clock() - stat.st_mtime
        extra: dict[str, Any] = {"age_s": round(age), "max_age_seconds": max_age}
        verdict, _, rest = first.partition(" ")
        if verdict != "ok":
            return _check("fail", f"last workspace-pull failed: {rest[:200] or first[:200]}", **extra)
        if age > max_age:
            return _check("fail", f"last successful workspace-pull is {age:.0f}s old", **extra)
        return _check("ok", f"workspace-pull at {rest[:40]}", **extra)
