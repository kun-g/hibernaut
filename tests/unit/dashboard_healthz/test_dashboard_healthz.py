from __future__ import annotations

import hashlib
import json
import socket
import sqlite3
import threading
import urllib.error
import urllib.request
from collections.abc import Callable, Iterator
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest.mock import Mock

import pytest

from agent_runtime.adapters.storage_sqlite.db import SCHEMA_SQL
from dashboard import DashboardServer, resolve_config
from dashboard.health import HealthProbes
from ledger.store_sqlite import _DDL as LEDGER_DDL  # pyright: ignore[reportPrivateUsage]

SECRETS = ("sk-live-healthz-secret-0001", "tb-mcp-healthz-secret-0002", "relay-token-healthz-0003")
NOW = 1_800_000_000.0


class _HubHandler(BaseHTTPRequestHandler):
    healthy = True
    relay_down_for: float | None = None

    def log_message(self, format: str, *args: Any) -> None:
        return None

    def do_GET(self) -> None:
        ok = self.path == "/switchboard/healthz"
        if self.path == "/relay/status":
            raw = json.dumps({"down_for_s": self.relay_down_for}).encode()
            self.send_response(200)
        elif not self.healthy:
            self.close_connection = True
            return
        else:
            raw = json.dumps({"status": "ok"} if ok else {"error": "not found"}).encode()
            self.send_response(200 if ok else 404)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(raw)))
        self.end_headers()
        self.wfile.write(raw)


@pytest.fixture
def hub() -> Iterator[str]:
    srv = ThreadingHTTPServer(("127.0.0.1", 0), _HubHandler)
    thread = threading.Thread(target=srv.serve_forever, kwargs={"poll_interval": 0.05}, daemon=True)
    thread.start()
    yield f"127.0.0.1:{srv.server_address[1]}"
    srv.shutdown()
    srv.server_close()
    thread.join(5)


def _closed_port() -> str:
    sock = socket.socket()
    sock.bind(("127.0.0.1", 0))
    port = sock.getsockname()[1]
    sock.close()
    return f"127.0.0.1:{port}"


@dataclass
class Env:
    root: Path
    hub: str
    enabled: bool = True
    daemon: str = ""
    wall: list[float] = field(default_factory=lambda: [NOW])
    mono: list[float] = field(default_factory=lambda: [1000.0])
    workspace_pull_status: Path | None = None

    @property
    def db(self) -> Path:
        return self.root / "state" / "hibernaut.db"

    @property
    def ledger(self) -> Path:
        return self.root / "state" / "ledger.db"

    def write_config(self) -> Path:
        cfg = self.root / "hibernaut.toml"
        cfg.write_text(
            f"""
[runtime]
db_path = "./state/hibernaut.db"

[channels]
host = "127.0.0.1"
port = {(self.daemon or self.hub).split(":")[1]}

[switchboard]
enabled = {str(self.enabled).lower()}
mode = "relay"
relay_url = "ws://{self.hub}/switchboard/ws/relay?token={SECRETS[2]}"
mcp_url = "http://{self.hub}/switchboard/mcp"
consumer_id = "hibernaut"

[credential_proxy]
token = "{SECRETS[0]}"
""",
            encoding="utf-8",
        )
        deploy = self.root / "deploy"
        deploy.mkdir(exist_ok=True)
        (deploy / "taskboard.env").write_text(f"TASKBOARD_MCP_TOKEN={SECRETS[1]}\n", encoding="utf-8")
        return cfg

    def sql(self, statement: str, params: tuple[Any, ...] = ()) -> None:
        conn = sqlite3.connect(self.db)
        try:
            conn.execute(statement, params)
            conn.commit()
        finally:
            conn.close()

    def server(self, *, hub_url: str | None = None) -> DashboardServer:
        cfg = resolve_config(
            config_path=self.write_config(),
            hub_url=hub_url,
            hub_deploy_dir=self.root / "deploy",
            workspace_pull_status=self.workspace_pull_status,
        )
        probes = HealthProbes(
            clock=lambda: self.wall[0],
            monotonic=lambda: self.mono[0],
        )
        return DashboardServer(cfg, port=0, health_probes=probes)


@pytest.fixture
def env(tmp_path: Path, hub: str, monkeypatch: pytest.MonkeyPatch) -> Env:
    monkeypatch.delenv("TASKBOARD_MCP_TOKEN", raising=False)
    monkeypatch.delenv("HIBERNAUT_WORKSPACE_PULL_STATUS", raising=False)
    e = Env(root=tmp_path, hub=hub)
    e.db.parent.mkdir(parents=True)
    conn = sqlite3.connect(e.db)
    conn.execute("PRAGMA journal_mode=WAL;")
    conn.execute("PRAGMA synchronous=OFF;")
    conn.executescript(SCHEMA_SQL)
    conn.close()
    lconn = sqlite3.connect(e.ledger)
    lconn.execute("PRAGMA synchronous=OFF;")
    for ddl in LEDGER_DDL:
        lconn.execute(ddl)
    lconn.commit()
    lconn.close()
    return e


def _get(server: DashboardServer, path: str = "/healthz") -> tuple[int, dict[str, Any], str]:
    try:
        with urllib.request.urlopen(server.base_url + path, timeout=10) as resp:
            raw = resp.read().decode("utf-8")
            return resp.status, json.loads(raw), raw
    except urllib.error.HTTPError as exc:
        raw = exc.read().decode("utf-8")
        return exc.code, json.loads(raw), raw


def _probe(env: Env, path: str = "/healthz", *, hub_url: str | None = None) -> tuple[int, dict[str, Any], str]:
    server = env.server(hub_url=hub_url)
    server.start()
    try:
        return _get(server, path)
    finally:
        server.stop()


def _event(env: Env, n: int, inbox_id: str, status: str) -> None:
    env.sql(
        "INSERT INTO event_inbox (event_id, inbox_id, source, external_id, occurred_at, payload_json, status) "
        "VALUES (?, ?, 'test', ?, '2026-12-01T00:00:00+00:00', '{}', ?)",
        (f"ev-{n}", inbox_id, f"x-{n}", status),
    )


def test_healthy_system_is_200_ok(env: Env) -> None:
    code, body, _ = _probe(env)
    assert code == 200
    assert body["status"] == "ok"
    assert set(body) >= {"status", "checked_at", "checks", "degraded", "warnings"}
    checks = body["checks"]
    assert checks["hb_db"]["status"] == "ok"
    assert checks["switchboard"]["status"] == "ok"
    assert checks["worker_leases"]["status"] == "ok"
    assert checks["workspace_pull"]["status"] == "skipped"
    assert body["warnings"] == []
    assert all(v == 0 for v in body["degraded"].values())


def test_business_failures_and_waiting_approvals_are_200_degraded(env: Env) -> None:
    _event(env, 1, "proj:a", "failed")
    _event(env, 2, "proj:a", "pending")
    env.sql(
        "INSERT INTO sessions (session_id, inbox_id, updated_at, status, pending_request_id) "
        "VALUES ('s1', 'proj:a', '2026-12-01T00:00:00+00:00', 'suspended', 'req-1')"
    )
    started = (datetime.fromtimestamp(NOW, UTC) - timedelta(hours=1)).isoformat()
    lconn = sqlite3.connect(env.ledger)
    lconn.execute(
        "INSERT INTO runs (run_id, schema_version, inbox_id, session_id, executor_id, runner_id, started_at, "
        "ended_at, duration_ms, outcome_kind, error_kind, error_summary) "
        "VALUES ('r1', '1', 'proj:a', 's1', 'sde', 'local', ?, ?, 10, 'emit', 'executor_crash', 'boom')",
        (started, started),
    )
    lconn.commit()
    lconn.close()

    code, body, _ = _probe(env)
    assert code == 200
    assert body["status"] == "degraded"
    assert body["degraded"]["failed_events"] == 1
    assert body["degraded"]["pending_events"] == 1
    assert body["degraded"]["pending_approvals"] == 1
    assert body["degraded"]["failed_runs_24h"] == 1
    assert body["warnings"]
    assert all(c["status"] != "fail" for c in body["checks"].values())


def test_unreadable_database_is_503(env: Env) -> None:
    env.db.unlink()
    env.db.write_bytes(b"this is not a sqlite database at all" * 200)
    code, body, _ = _probe(env)
    assert code == 503
    assert body["status"] == "unhealthy"
    assert body["checks"]["hb_db"]["status"] == "fail"


def test_missing_database_is_503(env: Env) -> None:
    env.db.unlink()
    code, body, _ = _probe(env)
    assert code == 503
    assert body["checks"]["hb_db"]["status"] == "fail"


def test_unreachable_switchboard_is_503(env: Env) -> None:
    env.hub = _closed_port()
    code, body, _ = _probe(env)
    assert code == 503
    assert body["status"] == "unhealthy"
    assert body["checks"]["switchboard"]["status"] == "fail"
    assert body["checks"]["hb_db"]["status"] == "ok"


def test_shadow_skips_retained_switchboard_urls(env: Env) -> None:
    env.enabled = False
    env.hub = _closed_port()
    code, body, _ = _probe(env)
    assert code == 200
    assert body["checks"]["switchboard"]["status"] == "skipped"
    code, body, _ = _probe(env, hub_url=f"http://{env.hub}")
    assert code == 503
    assert body["checks"]["switchboard"]["status"] == "fail"


@pytest.mark.parametrize("reply", [(404, None), (200, None), (200, "bad json"), (200, {}), (200, {"down_for_s": False})])
def test_missing_and_invalid_relay_status_share_grace(
    env: Env, monkeypatch: pytest.MonkeyPatch, reply: tuple[int, Any],
) -> None:
    from dashboard import health

    env.daemon = _closed_port()
    server = env.server()
    get_json = health.http_get_json
    response: tuple[int, Any] | None = None

    def probe(url: str, timeout: float) -> dict[str, Any]:
        if url == f"http://{env.daemon}/relay/status" and response is not None:
            code, body = response
            return {"ok": code == 200, "status_code": code, "body": body}
        return get_json(url, timeout)

    def expect(code: int, status: str, connected: bool | None = None) -> None:
        actual, body, _ = _get(server, "/healthz?force=1")
        check = body["checks"]["switchboard"]
        assert (actual, check["status"], check["relay"]["connected"]) == (code, status, connected)

    monkeypatch.setattr(health, "http_get_json", probe)
    server.start()
    try:
        expect(200, "warn")  # Connection refused.
        response = reply
        env.mono[0] += 299
        expect(200, "warn")
        env.mono[0] += 1
        expect(503, "fail")
        for age in (None, 400):
            response = (200, {"down_for_s": age})
            if age is None:
                expect(200, "ok", True)
            else:
                expect(503, "fail", False)
            response = reply
            expect(200, "warn")  # Either valid state starts a fresh grace period.
            env.mono[0] += 300
            expect(503, "fail")
    finally:
        server.stop()


def test_cache_hits_do_not_advance_relay_grace(env: Env, monkeypatch: pytest.MonkeyPatch) -> None:
    probed_at = []
    start = env.mono[0]

    def invalid_status(_handler):
        probed_at.append(env.mono[0] - start)
        return "invalid"

    monkeypatch.setattr(_HubHandler, "relay_down_for", property(invalid_status))
    server = env.server()
    server.start()
    try:
        for second in (*range(17), 296, 299, 300):
            env.mono[0] = start + second
            code, body, _ = _get(server)
            check = body["checks"]["switchboard"]
            assert (code, check["status"]) == ((503, "fail") if second == 300 else (200, "warn"))
            assert body["cached"] is (second % 4 != 0)
        assert probed_at == [0, 4, 8, 12, 16, 296, 300]
    finally:
        server.stop()


@pytest.mark.parametrize(("age", "force"), [(None, False), (0, True), (1.5, False)])
def test_refreshed_relay_status_ends_cached_outage(env: Env, monkeypatch: pytest.MonkeyPatch, age, force) -> None:
    monkeypatch.setattr(_HubHandler, "relay_down_for", "invalid")
    server = env.server()
    server.start()
    try:
        assert _get(server)[0] == 200
        env.mono[0] += 300
        assert _get(server)[0] == 503
        monkeypatch.setattr(_HubHandler, "relay_down_for", age)
        env.mono[0] += 1
        code, stale, _ = _get(server)
        assert code == 503 and stale["cached"]

        if not force:
            env.mono[0] += 3
        code, fresh, _ = _get(server, "/healthz?force=1" if force else "/healthz")
        assert code == 200 and not fresh["cached"]
        check = fresh["checks"]["switchboard"]
        assert check["status"] == ("ok" if age is None else "warn")
        assert check["relay"]["down_for_s"] == (None if age is None else round(age))

        monkeypatch.setattr(_HubHandler, "relay_down_for", "invalid")
        env.mono[0] += 4
        code, new_outage, _ = _get(server)
        assert code == 200 and not new_outage["cached"]
        assert new_outage["checks"]["switchboard"]["relay"]["connected"] is None
        env.mono[0] += 300
        assert _get(server)[0] == 503
    finally:
        server.stop()


def test_disconnect_age_survives_dashboard_restart(env: Env, monkeypatch: pytest.MonkeyPatch) -> None:
    # Each request starts a new dashboard. The hub still accepts HTTP on the relay port.
    for down_for, expected_code, status in ((299, 200, "warn"), (300, 503, "fail"), (None, 200, "ok")):
        monkeypatch.setattr(_HubHandler, "relay_down_for", down_for)
        code, body, _ = _probe(env)
        assert code == expected_code
        check = body["checks"]["switchboard"]
        assert check["status"] == status
        assert check["relay"]["down_for_s"] == down_for
        assert check["relay"]["connected"] is (down_for is None)


def test_failed_handshakes_preserve_relay_outage(env: Env, monkeypatch: pytest.MonkeyPatch) -> None:
    from switchboard import relay_agent
    from switchboard.relay_protocol import Close, WebSocketConnection, Welcome, encode_message
    from tests.support.switchboard_support import StaticCredentials

    monkeypatch.setattr(relay_agent, "time", SimpleNamespace(monotonic=lambda: env.mono[0]))
    agent = relay_agent.RelayAgent("ws://relay.test", "hb", lambda _: None, StaticCredentials())
    monkeypatch.setattr(_HubHandler, "relay_down_for", property(lambda _: agent.disconnected_for()))
    server = env.server()

    def assert_health(code: int, age: int | None) -> None:
        actual_code, body, _ = _get(server, "/healthz?force=1")
        relay = body["checks"]["switchboard"]["relay"]
        assert actual_code == code
        assert relay["down_for_s"] == age
        assert relay["connected"] is (age is None)

    def welcomed(epoch: int) -> Iterator[str | Close]:
        yield encode_message(Welcome("hb", epoch, heartbeat_sec=30, ack_timeout_sec=10))
        assert_health(200, None)
        env.mono[0] += 17  # Separate the disconnect timestamp from agent construction.
        yield Close(1000)

    def session(frames: Iterator[str | Close]) -> bool:
        ws = Mock(spec=WebSocketConnection, last_received=env.mono[0])
        ws.recv.side_effect = frames
        monkeypatch.setattr(relay_agent, "connect", lambda *args, **kwargs: ws)
        return agent._session()[0]

    server.start()
    try:
        assert session(welcomed(1))
        assert_health(200, 0)
        env.mono[0] += 301
        assert_health(503, 301)
        for age in (311, 321):
            env.mono[0] += 10
            assert not session(iter([Close(1008)]))  # Peer closed before Welcome.
            assert_health(503, age)
        assert session(welcomed(2))
    finally:
        agent.stop()
        server.stop()


def test_crashed_check_named_without_secret(env: Env, monkeypatch: pytest.MonkeyPatch) -> None:
    from dashboard.health import HealthMonitor

    def crash(*args):
        raise RuntimeError(SECRETS[0])

    monkeypatch.setattr(HealthMonitor, "_check_switchboard", crash)
    code, body, raw = _probe(env)
    assert code == 503
    assert body["checks"]["switchboard"]["status"] == "fail"
    assert "RuntimeError" in body["checks"]["switchboard"]["detail"]
    assert body["checks"]["hb_db"]["status"] == "ok"
    assert body["checks"]["workspace_pull"]["status"] == "skipped"
    assert SECRETS[0] not in raw


def test_zombie_lease_with_waiting_work_is_503(env: Env) -> None:
    env.sql("INSERT INTO worker_leases VALUES ('proj:stuck', 'w-1', ?)", (NOW - 1000,))
    _event(env, 1, "proj:stuck", "processing")
    code, body, _ = _probe(env)
    assert code == 503
    assert body["status"] == "unhealthy"
    leases = body["checks"]["worker_leases"]
    assert leases["status"] == "fail"
    assert [z["inbox_id"] for z in leases["stuck"]] == ["proj:stuck"]


def test_recently_expired_or_idle_leases_are_not_503(env: Env) -> None:
    env.sql("INSERT INTO worker_leases VALUES ('proj:recent', 'w-1', ?)", (NOW - 100,))
    _event(env, 1, "proj:recent", "processing")
    env.sql("INSERT INTO worker_leases VALUES ('proj:idle', 'w-2', ?)", (NOW - 5000,))
    env.sql("INSERT INTO worker_leases VALUES ('proj:live', 'w-3', ?)", (NOW + 60,))
    code, body, _ = _probe(env)
    assert code == 200
    leases = body["checks"]["worker_leases"]
    assert leases["status"] == "ok"
    assert leases["stuck"] == []
    assert leases["stale_idle"] == 1


def test_workspace_pull_status_file(env: Env) -> None:
    status = env.root / "workspace-pull.status"
    env.workspace_pull_status = status

    status.write_text("ok abc1234\n", encoding="utf-8")
    env.wall[0] = status.stat().st_mtime + 10
    code, body, _ = _probe(env)
    assert code == 200
    assert body["checks"]["workspace_pull"]["status"] == "ok"

    status.write_text("fail tracked files changed locally; not updated\n", encoding="utf-8")
    env.wall[0] = status.stat().st_mtime + 10
    code, body, _ = _probe(env)
    assert code == 503
    assert body["checks"]["workspace_pull"]["status"] == "fail"
    assert "tracked files changed locally" in body["checks"]["workspace_pull"]["detail"]

    status.write_text("ok abc1234\n", encoding="utf-8")
    env.wall[0] = status.stat().st_mtime + 3600
    code, body, _ = _probe(env)
    assert code == 503
    assert body["checks"]["workspace_pull"]["status"] == "fail"


def test_results_are_cached_until_ttl_or_force(env: Env, monkeypatch: pytest.MonkeyPatch) -> None:
    server = env.server()
    server.start()
    try:
        code, first, _ = _get(server)
        assert code == 200
        monkeypatch.setattr(_HubHandler, "healthy", False)
        _event(env, 1, "proj:a", "failed")
        code, cached, _ = _get(server)
        assert code == 200 and cached["cached"]
        assert cached["checked_at"] == first["checked_at"]
        assert cached["degraded"]["failed_events"] == 0
        code, fresh, _ = _get(server, "/healthz?force=1")
        assert code == 503 and not fresh["cached"]
        assert fresh["checks"]["switchboard"]["status"] == "fail"
        assert fresh["checks"]["switchboard"]["hub_healthz"]["status_code"] is None
        assert fresh["degraded"]["failed_events"] == 1
        monkeypatch.setattr(_HubHandler, "healthy", True)
        assert _get(server)[0] == 503
        env.mono[0] += 4
        code, recovered, _ = _get(server)
        assert code == 200 and not recovered["cached"]
        assert recovered["checks"]["switchboard"]["status"] == "ok"
    finally:
        server.stop()


def _file_digest(path: Path) -> str | None:
    return hashlib.sha256(path.read_bytes()).hexdigest() if path.exists() else None


def test_no_secrets_and_no_sqlite_writes(env: Env, monkeypatch: pytest.MonkeyPatch) -> None:
    _event(env, 1, "proj:a", "failed")
    env.sql("INSERT INTO worker_leases VALUES ('proj:stuck', 'w-1', ?)", (NOW - 1000,))
    _event(env, 2, "proj:stuck", "pending")
    watched = [env.db, env.ledger]
    wals = [Path(f"{env.db}-wal"), Path(f"{env.ledger}-wal")]
    before = [_file_digest(p) for p in watched]

    read_actions = {sqlite3.SQLITE_READ, sqlite3.SQLITE_SELECT, sqlite3.SQLITE_FUNCTION, sqlite3.SQLITE_PRAGMA}
    uris: list[str] = []
    writes: list[int] = []
    real_connect: Callable[..., sqlite3.Connection] = sqlite3.connect

    def _authorize(action: int, *_args: object) -> int:
        if action not in read_actions:
            writes.append(action)
        return sqlite3.SQLITE_OK

    def _connect(database: Any, *args: Any, **kwargs: Any) -> sqlite3.Connection:
        uris.append(str(database))
        conn = real_connect(database, *args, **kwargs)
        conn.set_authorizer(_authorize)
        return conn

    monkeypatch.setattr(sqlite3, "connect", _connect)
    code, body, raw = _probe(env)
    monkeypatch.undo()

    assert code == 503
    assert body["checks"]["worker_leases"]["status"] == "fail"
    assert uris and all(u.startswith("file:") and u.endswith("?mode=ro") for u in uris)
    assert writes == []
    assert [_file_digest(p) for p in watched] == before
    # A reader of a WAL database with no open writer may create an empty -wal; no frames means nothing was written.
    assert all(not w.exists() or w.stat().st_size == 0 for w in wals)
    for secret in SECRETS:
        assert secret not in raw
