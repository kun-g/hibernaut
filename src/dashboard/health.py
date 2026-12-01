from __future__ import annotations

import sqlite3
import subprocess
import threading
import time
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from typing import Any, Literal, cast
from urllib.parse import urlparse

from dashboard.config import DashboardConfig, safe_read_toml
from dashboard.snapshot import (
    as_dict,
    http_get_json,
    is_hb_daemon_command,
    open_ro_sqlite,
    table_exists,
)

CheckStatus = Literal["ok", "warn", "fail", "skipped"]
HealthStatus = Literal["ok", "degraded", "unhealthy"]
RelayObservation = tuple[bool | None, str]

_REQUIRED_HB_TABLES = ("event_inbox", "sessions", "worker_leases")
_FAILED_RUN_WINDOW = timedelta(hours=24)


def probe_relay_connection(relay_url: str) -> RelayObservation:
    parsed = urlparse(relay_url)
    try:
        port = parsed.port
    except ValueError:
        port = None
    port = port or (443 if parsed.scheme in ("wss", "https") else 80)
    try:
        ps = subprocess.run(["ps", "-eo", "pid=,command="], capture_output=True, text=True, timeout=3, check=False)
    except (OSError, subprocess.SubprocessError):
        return None, "ps unavailable"
    pids: list[str] = []
    for line in ps.stdout.splitlines():
        parts = line.strip().split(None, 1)
        if len(parts) == 2 and parts[0].isdigit() and is_hb_daemon_command(parts[1]):
            pids.append(parts[0])
    if not pids:
        return False, "hb daemon process not found"
    try:
        lsof = subprocess.run(
            ["lsof", "-a", "-p", ",".join(pids), f"-iTCP:{port}", "-sTCP:ESTABLISHED", "-n", "-P", "-t"],
            capture_output=True,
            text=True,
            timeout=3,
            check=False,
        )
    except (OSError, subprocess.SubprocessError):
        return None, "lsof unavailable"
    if lsof.stdout.strip():
        return True, f"hb daemon has an established connection to port {port}"
    # lsof exits 1 when nothing matched.
    if lsof.returncode in (0, 1):
        return False, f"hb daemon has no established connection to port {port}"
    return None, f"lsof exited {lsof.returncode}"


@dataclass(frozen=True, slots=True)
class HealthProbes:
    relay_connection: Callable[[str], RelayObservation] = probe_relay_connection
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


class HealthMonitor:
    def __init__(self, cfg: DashboardConfig, probes: HealthProbes | None = None) -> None:
        self._cfg = cfg
        self._probes = probes or HealthProbes()
        # One evaluation at a time: concurrent monitors share the cache and the relay down-since clock.
        self._lock = threading.Lock()
        self._cached: tuple[float, int, dict[str, Any]] | None = None
        self._relay_down_since: float | None = None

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
                    "checked_at": self._checked_at(),
                    "checks": cast(dict[str, Any], {}),
                    "degraded": cast(dict[str, int], {}),
                    "warnings": [f"health evaluation crashed: {type(exc).__name__}"],
                }
            self._cached = (now, code, body)
            return code, {**body, "cached": False}

    def _checked_at(self) -> str:
        return datetime.fromtimestamp(self._probes.clock(), UTC).astimezone().isoformat(timespec="seconds")

    def _evaluate(self) -> tuple[int, dict[str, Any]]:
        cfg = self._cfg
        hb_cfg = safe_read_toml(cfg.hb_config_path)
        business = _BusinessCounts()
        checks: dict[str, dict[str, Any]] = {}

        conn = open_ro_sqlite(cfg.hb_db_path)
        try:
            checks["hb_db"] = self._check_hb_db(conn)
            if checks["hb_db"]["status"] == "ok" and conn is not None:
                checks["worker_leases"] = self._check_leases(conn)
                self._count_hb_business(conn, business)
            else:
                checks["worker_leases"] = _check("skipped", "hibernaut.db unavailable")
        finally:
            if conn is not None:
                conn.close()
        self._count_failed_runs(business)
        checks["switchboard"] = self._check_switchboard(hb_cfg)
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
        if not hub:
            self._relay_down_since = None
            if enabled:
                return _check("fail", "switchboard is enabled but no hub URL is configured")
            return _check("skipped", "switchboard not configured")

        probe = http_get_json(f"{hub}/switchboard/healthz", 5.0)
        hub_info = {"status_code": probe["status_code"], "latency_ms": probe["latency_ms"]}
        if not probe["ok"]:
            reason = probe["error"] or f"HTTP {probe['status_code']}"
            return _check("fail", f"hub /switchboard/healthz unreachable: {reason}", hub_healthz=hub_info)
        if not relay_mode:
            self._relay_down_since = None
            return _check("ok", "hub /switchboard/healthz answered 200", hub_healthz=hub_info)

        relay_url = sb.get("relay_url")
        connected, why = self._probes.relay_connection(relay_url if isinstance(relay_url, str) else "")
        grace = self._cfg.relay_grace_seconds
        relay: dict[str, Any] = {"connected": connected, "grace_seconds": grace, "down_for_s": None}
        if connected is None:
            return _check("warn", f"relay connection state unknown: {why}", hub_healthz=hub_info, relay=relay)
        if connected:
            self._relay_down_since = None
            return _check("ok", "hub answered and the relay link is connected", hub_healthz=hub_info, relay=relay)
        now = self._probes.monotonic()
        if self._relay_down_since is None:
            self._relay_down_since = now
        down_for = now - self._relay_down_since
        relay["down_for_s"] = round(down_for)
        if down_for >= grace:
            return _check("fail", f"relay disconnected for {down_for:.0f}s: {why}", hub_healthz=hub_info, relay=relay)
        return _check("warn", f"relay disconnected for {down_for:.0f}s: {why}", hub_healthz=hub_info, relay=relay)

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
