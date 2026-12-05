# The read-only remote agent node (docs/runner.md §10): the node's service, what its CLI may read, and Hibernaut's side.
from __future__ import annotations

import hashlib
import http.client
import json
import os
import signal
import sqlite3
import subprocess
import sys
import textwrap
import time
from collections.abc import Callable, Iterator
from contextlib import closing
from pathlib import Path
from typing import Any

import pytest

from tests.support.fake_gated_cli import install_gated_cli
from tests.support.runner_support import ROOT, SRC, commit, free_port, seed_repo, write_token
from tests.support.runner_tool_gate import plan


REMOTE_ID = "remote-node"
AGENT = "remote-claude"
INBOX = "hibernaut:83"
# A task inbox where nothing names the remote agent: it stays on this machine's own executor.
OTHER = "hibernaut:82"


def _fake_claude(directory: Path, log: Path) -> Path:
    fake = install_gated_cli(directory, "fake")
    wrapper = directory / "claude"
    wrapper.write_text(f'#!/bin/sh\nFAKE_LOG="{log}" exec "{fake}" "$@"\n', encoding="utf-8")
    wrapper.chmod(0o755)
    return wrapper


ORIGINAL_CLI = textwrap.dedent(
    """
    import json, sys
    events = json.loads((sys.stdin.read() or sys.argv[-1]).split("## events\\n", 1)[1])
    print(json.dumps({"outcome": "emit", "messages": ["original path: " + events[-1]["payload"]["text"]]}))
    """
)


class Deployment:
    def __init__(self, root: Path) -> None:
        self.root = root
        self.checkout = root / "hb-checkout"
        seed_repo(self.checkout)
        (root / "cli.py").write_text(ORIGINAL_CLI)
        self.port = free_port()
        self.config = root / "hibernaut.toml"
        self.hb_log = root / "hb.log"
        self.hb: subprocess.Popen[bytes] | None = None
        self.seq = 0

    def write_base(self, extra: str = "") -> None:
        text = (
            f'[runtime]\ndb_path = "{self.root}/hb.db"\nmemory_root = "{self.root}/mem"\ndefault_executor = "cli"\n'
            f'[channels]\nport = {self.port}\n'
            f'[executors.cli]\ncommand = "{sys.executable}"\nargs = ["{self.root}/cli.py"]\ntimeout_seconds = 30\n'
            f'[projects.hibernaut]\nrepo = "fixture/test"\ncheckout = "{self.checkout}"\nworktree_backend = "git"\n'
            f'inbox_id = ["proj:hibernaut", "hibernaut:.*"]\n{extra}'
        )
        draft = self.root / "draft.toml"
        draft.write_text(text)
        draft.replace(self.config)

    def start_hb(self, *, fast_retry: bool = False) -> None:
        entry = ("-m", "agent_runtime.app.main")
        if fast_retry:
            entry = ("-c", "from agent_runtime.adapters import runner_bridge; runner_bridge._NODE_POLL_SECONDS = 0.02; "
                           "from agent_runtime.app.main import main; main()")
        self.launch_hb(entry)

    def launch_hb(self, entry: tuple[str, ...]) -> None:
        with self.hb_log.open("ab") as stream:
            self.hb = subprocess.Popen(
                [sys.executable, *entry, "--config", str(self.config),
                 "--config-poll-interval", "0.01", "--outbox-interval", "0.01"],
                cwd=self.root, env={**os.environ, "PYTHONPATH": str(SRC)}, stdout=stream, stderr=stream,
            )
        self.until(self.http_ready)

    def http_ready(self) -> bool:
        conn = http.client.HTTPConnection("127.0.0.1", self.port, timeout=2)
        try:
            conn.request("POST", "/readiness-probe")
            return conn.getresponse().status == 404
        except ConnectionRefusedError:
            return False
        finally:
            conn.close()

    def close(self) -> None:
        for proc in (self.hb,):
            if proc is not None and proc.poll() is None:
                proc.terminate()
                proc.terminate()
                try:
                    proc.wait(timeout=20)
                except subprocess.TimeoutExpired:
                    proc.kill()
                    proc.wait()

    def until(self, check: Callable[[], Any], timeout: float = 25.0, *, interval: float = 0.01) -> Any:
        deadline = time.monotonic() + timeout
        while not (value := check()):
            assert self.hb is None or self.hb.poll() is None, self.logs()
            assert time.monotonic() < deadline, self.logs()
            time.sleep(interval)
        return value

    def logs(self) -> str:
        return "\n".join(p.read_text() for p in (self.hb_log,) if p.exists())

    def _post(self, body: dict[str, Any]) -> dict[str, Any] | None:
        conn = http.client.HTTPConnection("127.0.0.1", self.port, timeout=5)
        try:
            conn.request("POST", "/events", json.dumps(body), {"Content-Type": "application/json"})
            response = conn.getresponse()
            data: dict[str, Any] = json.loads(response.read())
            assert response.status == 202, data
            return data
        except ConnectionRefusedError:
            return None
        finally:
            conn.close()

    def post(self, inbox: str, *, key: str | None = None, **payload: Any) -> str:
        self.seq += 1
        body: dict[str, Any] = {
            "inbox_id": inbox, "external_id": f"e{self.seq}",
            "payload": {"text": f"t{self.seq}", **payload},
            # Also the work_key of the original path's worktree.
            "correlation_key": key or f"github:fixture/test#{self.seq}",
        }
        data = self._post(body)
        assert data is not None
        return str(data["event_id"])

    def rows(self, sql: str, *params: Any, db: str = "hb.db") -> list[sqlite3.Row]:
        with closing(sqlite3.connect(self.root / db, timeout=5)) as conn:
            conn.row_factory = sqlite3.Row
            return conn.execute(sql, params).fetchall()

    def status(self, event_id: str) -> str:
        return str(self.rows("SELECT status FROM event_inbox WHERE event_id = ?", event_id)[0]["status"])

    def finished(self, *event_ids: str, timeout: float = 25.0) -> None:
        with closing(sqlite3.connect(self.root / "hb.db", timeout=5)) as db:
            def all_done() -> bool:
                return all(db.execute("SELECT status FROM event_inbox WHERE event_id = ?", (e,)).fetchone() == ("done",)
                           for e in event_ids)
            self.until(all_done, timeout=timeout, interval=0.01)

    def outbox(self, inbox: str) -> list[str]:
        return [r["content"] for r in self.rows("SELECT content FROM outbox WHERE inbox_id = ? ORDER BY seq", inbox)]

    def runs(self, inbox: str) -> list[sqlite3.Row]:
        return self.rows("SELECT * FROM runs WHERE inbox_id = ? ORDER BY started_at", inbox, db="ledger.db")

    def ledger_log(self, run: sqlite3.Row) -> str:
        assert str(run["log_ref"]).startswith("local://"), dict(run)
        (path,) = (self.root / "logs").rglob(f"{run['run_id']}.log")
        return path.read_text()

    def assert_original_path(self, inbox: str, *, key: str | None = None) -> None:
        before = len(self.outbox(inbox))
        self.finished(self.post(inbox, key=key))
        assert self.outbox(inbox)[before:] == [f"original path: t{self.seq}"]
        assert (self.runs(inbox)[-1]["executor_id"], self.runs(inbox)[-1]["runner_id"]) == ("cli", "local")


def agent_toml(path: Path, *, repo: Path, port: int, token_file: Path, command: Path) -> Path:
    path.write_text(
        f'[runner]\nrunner_id = "{REMOTE_ID}"\nmax_concurrent = 1\nworktree_backend = "git"\n'
        'interactive_surface = "none"\nreadonly_only = true\nstate_dir = "state"\nlogs_dir = "logs"\n'
        '[namespaces.hb]\nprefix = "hb"\nallowed_callers = ["hibernaut"]\n'
        f'[projects.hibernaut]\ncheckout_path = "{repo}"\ndefault_base_ref = "main"\n'
        f'[executors.{AGENT}]\ncli = "claude"\ncommand = "{command}"\n'
        f'[relay]\nurl = "ws://127.0.0.1:{port}/ws/runner"\ntoken_file = "{token_file}"\n',
        encoding="utf-8",
    )
    return path


def _first_order() -> dict[str, Any]:
    text = (ROOT / "deploy/runner/REMOTE.md").read_text(encoding="utf-8")
    body = text.split("/events", 1)[1].split("-d '", 1)[1].split("'", 1)[0]
    order: dict[str, Any] = json.loads(body)
    return order


def _first_order_query() -> str:
    text = (ROOT / "deploy/runner/REMOTE.md").read_text(encoding="utf-8")
    return text.split('sqlite3 ledger.db "', 1)[1].split('"', 1)[0]


class RemoteDeployment(Deployment):
    def __init__(self, root: Path) -> None:
        super().__init__(root)
        self.node = root / "node"
        self.node_repo = self.node / "repo"
        seed_repo(self.node_repo)
        (self.node_repo / "README.md").write_text("only on the node", encoding="utf-8")
        commit(self.node_repo, "node only")
        self.node_token = write_token(self.node / "relay.token")
        (root / "node-relay.token").touch(mode=0o600)
        (root / "node-relay.token").write_text(self.node_token, encoding="ascii")
        self.remote_port = free_port()
        self.cli_log, self.node_log = self.node / "cli.log", self.node / "node.log"
        self.node_config = agent_toml(
            self.node / "agent-runner.toml", repo=self.node_repo, port=self.remote_port,
            token_file=self.node / "relay.token", command=_fake_claude(self.node / "bin", self.cli_log),
        )
        self.node_proc: subprocess.Popen[bytes] | None = None
        self.runner_enabled = True

    def write(self, *, extra: str = "", node_wait_seconds: float = 8) -> None:
        self.write_base(extra=(
            f'[executors.{AGENT}]\ncommand = "/usr/bin/false"\nmax_concurrency = 1\n'
            f'[runner]\nenabled = {str(self.runner_enabled).lower()}\nmode = "relay"\nexecutors = ["{AGENT}"]\n'
            'readonly_only = true\nallow_tools = ["Read", "Grep", "Glob"]\n'
            f'node_wait_seconds = {node_wait_seconds}\n'
            f'listen_port = {self.remote_port}\ntoken_file = "node-relay.token"\n{extra}'
        ))

    def stop_hb(self) -> None:
        assert self.hb is not None
        self.hb.terminate()
        self.hb.terminate()
        self.hb.wait(timeout=20)
        self.hb = None

    def start_node(self) -> None:
        with self.node_log.open("ab") as stream:
            self.node_proc = subprocess.Popen(
                [sys.executable, "-m", "runner.agent_service", "--config", str(self.node_config)], cwd=self.node,
                env={**os.environ, "PYTHONPATH": str(SRC), "GH_TOKEN": "synthetic-service-token"},
                stdout=stream, stderr=stream,
            )
        deadline = time.monotonic() + 20
        while "relay connected" not in self.node_log.read_text():
            assert self.node_proc.poll() is None and time.monotonic() < deadline, self.node_log.read_text()
            time.sleep(0.01)

    def stop_node(self) -> int:
        assert self.node_proc is not None
        self.node_proc.send_signal(signal.SIGTERM)
        return self.node_proc.wait(timeout=20)

    def close(self) -> None:
        if self.node_proc is not None and self.node_proc.poll() is None:
            self.stop_node()
        super().close()

    def cli(self, kind: str) -> list[dict[str, Any]]:
        if not self.cli_log.exists():
            return []
        return [e for e in map(json.loads, self.cli_log.read_text().splitlines()) if e["kind"] == kind]

    def ask(self, *calls: tuple[str, dict[str, Any]], **payload: Any) -> str:
        return self.post(INBOX, agent_id=AGENT, **{"text": plan(*calls), **payload})

    def node_run_log(self, run: sqlite3.Row, *, owner: str = INBOX) -> Path:
        line = next(x for x in self.ledger_log(run).splitlines() if x.startswith("runner://"))
        location, *pairs = line.split()
        facts = dict(p.split("=", 1) for p in pairs)
        path = self.node / "logs" / location.removeprefix(f"runner://{REMOTE_ID}/")
        assert path.name == f"{facts['run_id']}.log"
        assert hashlib.sha256(path.read_bytes()).hexdigest() == facts["sha256"]
        assert f"run {facts['run_id']} accepted (executor {AGENT}, owner {owner})" in self.node_log.read_text()
        return path


@pytest.fixture
def remote(tmp_path: Path) -> Iterator[RemoteDeployment]:
    deployment = RemoteDeployment(tmp_path)
    try:
        yield deployment
    finally:
        deployment.close()
        logs = [p for p in (deployment.hb_log, deployment.node_log, *tmp_path.rglob("run_*.log")) if p.exists()]
        secrets = (deployment.node_token, "synthetic-service-token")
        assert [p.name for p in logs if any(s in p.read_text() for s in secrets)] == []
