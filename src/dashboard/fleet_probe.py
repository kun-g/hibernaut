"""Read-only probe run with the service account's Python, locally or on an SSH host."""
from __future__ import annotations

import json
import os
import socket
import sqlite3
import subprocess
import sys
import tomllib
import time
from contextlib import closing
from datetime import UTC, datetime
from pathlib import Path
from typing import Any
from urllib.parse import urlsplit


def _names(pid: int, *filters: str) -> list[str] | None:
    try:
        proc = subprocess.run(["lsof", "-nP", "-a", "-p", str(pid), *filters, "-Fn"],
                              capture_output=True, text=True, timeout=4, check=False)
    except (OSError, subprocess.SubprocessError):
        return None
    if proc.returncode not in (0, 1) or proc.stderr.strip():
        return None
    return [s[1:] for s in proc.stdout.splitlines() if s.startswith("n")]


def _db(path: Path) -> sqlite3.Connection:
    conn = sqlite3.connect(path.resolve().as_uri() + "?mode=ro", uri=True, timeout=2)
    deadline = time.monotonic() + 1
    conn.set_progress_handler(lambda: int(time.monotonic() > deadline), 10000)
    conn.row_factory = sqlite3.Row
    return conn


def reclaim_summary(path: Path) -> dict[str, Any]:
    with closing(_db(path)) as db:
        db.execute("BEGIN")
        # routed_work_key identifies an autonomous workspace in the #230 control ledger.
        where = "FROM node_workspaces WHERE routed_work_key IS NOT NULL"
        blocked = "status='pending' AND result LIKE 'blocked (%run_active%):%'"
        counts = dict(db.execute(
            f"SELECT count(*) AS total, count(*) FILTER (WHERE status='pending') AS pending, "
            f"count(*) FILTER (WHERE {blocked}) AS blocked, count(*) FILTER (WHERE status='reclaimed') AS reclaimed, "
            f"count(*) FILTER (WHERE kept_ref<>'' AND status='reclaimed') AS preserved {where}"
        ).fetchone())
        rows = db.execute(
            f"SELECT runner_id, routed_work_key AS work_key, status, kept_ref, updated_at, "
            f"({blocked}) AS lease_blocked, (status='reclaimed' AND result LIKE '%nothing missing from the remote%') "
            f"AS already_pushed, CASE WHEN status='pending' THEN "
            f"CASE WHEN result='' THEN 'waiting' WHEN result LIKE '%runner_offline%' THEN 'offline' "
            "WHEN result LIKE 'not kept here (%' THEN 'hub_save_failed' "
            "WHEN result LIKE 'blocked (%): leftovers not saved:%' THEN 'node_save_failed' "
            f"WHEN result LIKE 'blocked%' THEN 'blocked' ELSE 'retry' END END AS retry {where} "
            "ORDER BY (status='pending') DESC, updated_at DESC, owner_scope, work_key LIMIT 50"
        )
        return {**counts, "rows": [dict(row) for row in rows]}


def _unit_pid(unit: str) -> int | None:
    try:
        proc = subprocess.run(["systemctl", "--user", "show", unit, "-p", "MainPID", "--value"],
                              env={**os.environ, "XDG_RUNTIME_DIR": f"/run/user/{os.getuid()}"},
                              capture_output=True, text=True, timeout=3, check=False)
    except (OSError, subprocess.SubprocessError):
        return None
    return int(proc.stdout.strip()) if proc.returncode == 0 and proc.stdout.strip().isdigit() else None


def _upstream(pid: int, url: str) -> bool | None:
    endpoint = urlsplit(url)
    if not endpoint.hostname:
        return None
    port = endpoint.port or (443 if endpoint.scheme == "wss" else 80)
    links = _names(pid, f"-iTCP:{port}", "-sTCP:ESTABLISHED")
    if links is None:
        return None
    try:
        addresses = {str(info[4][0]) for info in socket.getaddrinfo(endpoint.hostname, port)}
    except OSError:
        return None
    peers = {link.partition("->")[2].rpartition(":")[0].strip("[]") for link in links
             if link.endswith(f":{port}")}
    # DNS can rotate while an existing connection is open; a different peer is inconclusive.
    return True if peers & addresses else (None if peers else False)


def controller(path: Path) -> dict[str, Any]:
    # Use the monitor shipped with the deployed checkout and its configured checks.
    sys.path.insert(0, str(path.parent / "src"))
    from dashboard.config import resolve_config
    from dashboard.health import HealthMonitor

    cfg = resolve_config(config_path=path)
    config = tomllib.loads(path.read_text())
    _, health = HealthMonitor(cfg).check()
    sb = config.get("switchboard", {})
    supervisor = _unit_pid("hibernaut.service")
    pid: int | None = None
    if supervisor is not None:
        try:
            processes = subprocess.check_output(["ps", "-eo", "pid=,ppid=,args="], text=True, timeout=3)
            pid = next((int(p[0]) for line in processes.splitlines()
                        if len(p := line.split()) >= 5 and p[1] == str(supervisor)
                        and p[3:5] == ["-m", "agent_runtime.app.main"]), 0)
        except (OSError, subprocess.SubprocessError):
            pid = None
    port = config.get("channels", {}).get("port", 8080)
    listen = _names(pid, f"-iTCP:{port}", "-sTCP:LISTEN") if pid else None
    reachable = None
    if listen or (supervisor is None and pid is None):
        host = config.get("channels", {}).get("host", "127.0.0.1")
        try:
            with socket.create_connection((host, port), timeout=2):
                reachable = True
        except OSError:
            reachable = False
    elif listen is not None or pid == 0:
        reachable = False
    runner = config.get("runner", {})
    links = _names(pid, f"-iTCP:{runner['listen_port']}", "-sTCP:ESTABLISHED") if pid and runner.get("listen_port") else None
    live_nodes: list[dict[str, Any]] | None = None
    if runner.get("mode") == "relay" and runner.get("listen_port") and not runner.get("tls_cert_file"):
        try:
            import urllib.request
            with urllib.request.urlopen(f"http://127.0.0.1:{runner['listen_port']}/status", timeout=2) as resp:
                payload = json.loads(resp.read().decode("utf-8"))
                if isinstance(payload.get("nodes"), list):
                    live_nodes = payload["nodes"]
        except Exception:
            live_nodes = None
    try:
        reclaim = reclaim_summary(cfg.hb_db_path)
    except sqlite3.Error:
        reclaim = None
    sb_relay = _upstream(pid, sb["relay_url"]) if pid and sb.get("mode") == "relay" and sb.get("relay_url") else None
    if sb_relay is None:
        relay_state = health["checks"].get("switchboard", {}).get("relay", {}).get("connected")
        if isinstance(relay_state, bool):
            sb_relay = relay_state
    return {"pid": pid, "supervisor": supervisor, "ccpeer": _unit_pid("hibernaut-ccpeer.service"),
            "reachable": reachable,
            "health": health["status"], "business": health["degraded"], "checks": {
                k: v["status"] for k, v in health["checks"].items()},
            "sb_relay": sb_relay, "reclaim": reclaim,
            "registered": list(runner.get("nodes", {})), "links": links, "live_nodes": live_nodes}


def _node_pid(path: Path, state: Path) -> int | None:
    # A host may have several node identities. Only the process holding this state lock
    # with this config owns these receipts and this relay connection.
    lock = state / "runner.lock"
    if not lock.exists():
        return None
    found = subprocess.run(["lsof", "-t", str(lock)], capture_output=True, text=True, timeout=4, check=False)
    if found.returncode == 1 and not found.stderr and not found.stdout:
        return 0
    if found.returncode or not found.stdout.strip().isdigit():
        return None
    pid = int(found.stdout.strip())
    cmd = subprocess.check_output(["ps", "-p", str(pid), "-o", "args="], text=True, timeout=3).strip()
    _, marker, arg = cmd.partition(" -m agent_runtime.app.autonomous_node --config")
    if not marker or not arg.startswith((" ", "=")):
        return None
    actual = Path(arg[1:]).expanduser()
    if not actual.is_absolute():
        dirs = _names(pid, "-d", "cwd")
        if not dirs or len(dirs) != 1:
            return None
        actual = Path(dirs[0]) / actual
    return pid if actual.resolve() == path else None


def node(path: Path) -> dict[str, Any]:
    config = tomllib.loads(path.read_text())
    runner = config["runner"]
    state = (path.parent / Path(runner["state_dir"]).expanduser()).resolve()
    result: dict[str, Any] = {"id": runner["runner_id"], "capacity": runner.get("max_concurrent"),
                              "used": None, "links": None}
    pid = _node_pid(path, state)
    if pid == 0:
        return {**result, "links": []}
    if pid is None:
        return result
    relay = urlsplit(str(config["relay"]["url"]))
    links = _names(pid, f"-iTCP:{relay.port or (443 if relay.scheme == 'wss' else 80)}", "-sTCP:ESTABLISHED")
    result["links"] = links
    # Only unfinished receipts from this process lifetime represent current work. A crash
    # leaves the same marker on disk. ps reports start time to the second, so ties are unknown.
    try:
        birth = subprocess.check_output(["ps", "-p", str(pid), "-o", "lstart="],
                                       env={**os.environ, "LC_ALL": "C"}, text=True, timeout=3).strip()
        started = time.mktime(time.strptime(birth, "%a %b %d %H:%M:%S %Y"))
        with closing(_db(state / "autonomous_workspaces.db")) as db:
            rows = db.execute("SELECT json_extract(result,'$.started_at') FROM autonomous_receipts "
                              "WHERE json_extract(result,'$.error_summary')=?", (
                "node stopped before recording completion; inspect workspace before retrying",))
            pending = [datetime.fromisoformat(row[0]).timestamp() for row in rows]
            if not any(started <= ts < started + 1 for ts in pending):
                result["used"] = sum(ts >= started + 1 for ts in pending)
    except (ValueError, OSError, subprocess.SubprocessError, sqlite3.Error):
        pass
    return result


if __name__ == "__main__":
    kind, source = sys.argv[1:]
    observed = datetime.now(UTC).isoformat(timespec="seconds")
    data = (controller if kind == "controller" else node)(Path(source).expanduser().resolve())
    print(json.dumps({**data, "observed_at": observed}))
