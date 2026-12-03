import json
import os
import re
import secrets
import signal
import socket
import sqlite3
import subprocess
import sys
import time
from contextlib import closing, contextmanager
from pathlib import Path
from urllib.request import Request, urlopen

from tests.support.coder_reviewer import fake_command, git
from tests.support.sde_executor import make_base_repo

ROOT = Path(__file__).resolve().parents[2]
HUB = "agent_runtime.app.main"
NODE = "agent_runtime.app.autonomous_node"


def port():
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def until(probe, limit=20):
    deadline = time.monotonic() + limit
    while time.monotonic() < deadline:
        result = probe()
        if result:
            return result
        time.sleep(.025)
    raise AssertionError(f"timed out waiting for {probe}")


class Trial:
    def __init__(self, root):
        self.root = root
        self.repo = make_base_repo(root)
        git(self.repo, "config", "user.name", "trial")
        git(self.repo, "config", "user.email", "trial@example.invalid")
        self.hb, self.node = re.findall(r"```toml\n(.*?)```", (ROOT / "docs/requirements/autonomous-runner-v2.md").read_text(), re.S)
        (root / "relay.token").write_text(secrets.token_hex(24))
        (root / "relay.token").chmod(0o600)
        (root / "home").mkdir()
        fake_command(root)
        self.env = {
            "HOME": str(root / "home"), "PATH": f"{root}{os.pathsep}{os.defpath}",
            "PYTHONPATH": os.pathsep.join([str(ROOT / "src"), str(ROOT)]), "PYTHONUNBUFFERED": "1",
            "GIT_CONFIG_NOSYSTEM": "1", "FAKE_PLAN": str(root / "plan"), "FAKE_CLAUDE_LOG": str(root / "model.jsonl"),
        }
        self.write(self.hb, self.node)

    def write(self, hb, node):
        (self.root / "hibernaut.toml").write_text(hb)
        (self.root / "autonomous-node.toml").write_text(node)

    def command(self, module):
        config = "hibernaut.toml" if module == HUB else "autonomous-node.toml"
        return [sys.executable, "-m", module, "--config", config]

    def check(self, module):
        return subprocess.run([*self.command(module), "--check"], env=self.env, cwd=self.root, capture_output=True,
                              text=True, timeout=20)

    @contextmanager
    def running(self, module, config=None):
        cmd = self.command(module)
        if config is not None:
            cmd[-1] = config
        logfile = self.root / f"{config or module}.log"
        with logfile.open("w") as stream, subprocess.Popen(cmd, env=self.env, cwd=self.root,
                 stdout=stream, stderr=subprocess.STDOUT, start_new_session=True) as proc:
            try:
                yield proc
            finally:
                (self.root / "release").touch()
                proc.terminate()
                try:
                    proc.wait(8)
                except subprocess.TimeoutExpired:
                    os.killpg(proc.pid, signal.SIGKILL)
                    proc.wait()

    def post(self, inbox, external_id, payload, key):
        request = Request(f"http://127.0.0.1:{self.http}/events", data=json.dumps({
            "inbox_id": inbox, "external_id": external_id, "payload": payload, "correlation_key": key,
        }).encode(), headers={"Content-Type": "application/json"})
        with urlopen(request, timeout=5) as response:
            assert response.status == 202
            return json.load(response)["event_id"]

    def rows(self, sql, params=(), db="hibernaut.db"):
        with closing(sqlite3.connect(f"file:{self.root / db}?mode=ro", uri=True)) as conn:
            return conn.execute(sql, params).fetchall()

    def messages(self, inbox):
        return "\n".join(r[0] for r in self.rows("SELECT content FROM outbox WHERE inbox_id=? ORDER BY seq", (inbox,)))

    def connected(self):
        return "relay connected" in (self.root / f"{NODE}.log").read_text()
