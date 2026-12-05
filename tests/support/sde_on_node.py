from __future__ import annotations

import asyncio
import json
import subprocess
import sys
import tempfile
from pathlib import Path
from typing import Any
from unittest.mock import Mock

from agent_runtime.adapters.delivery import PRDelivery
from agent_runtime.adapters.executor_cli import OrcaWorktreeManager
from agent_runtime.adapters.executor_cli.claude_code import ClaudeCodeProfile
from agent_runtime.adapters.executor_cli.node_reclaim import NodeWorkspaceReclaimer
from agent_runtime.adapters.executor_cli.remote_dev import BashPolicy, RemoteDevelopment
from agent_runtime.adapters.executor_cli.sde import SDEExecutor, SDEOptions
from agent_runtime.adapters.storage_sqlite import SQLiteDatabase, SQLiteSessionStoreAdapter
from agent_runtime.adapters.storage_sqlite.node_workspaces import SQLiteNodeWorkspaceStore
from agent_runtime.adapters.storage_sqlite.tasks import SQLiteTaskMetadataStore
from agent_runtime.adapters.storage_sqlite.workspaces import SQLiteWorkspaceStore
from agent_runtime.core.models import Event, PermissionDecision, SessionRef, Suspend
from runner.config import NamespacePolicy, ProjectCheckout, RunnerConfig
from runner.daemon import RunnerDaemon
from runner.registry import WorkspaceAffinityStore
from runner.transport.relay_client import RunnerRelayAgent
from runner.transport.relay_hub import RunnerRelayHub
from runner.worker_service import worker_driver
from runner.workspace_guard import workspace_write_refusal

TOKEN = "tok-sde-on-node-0123456789abcdef0123"
INBOX = "proj:demo"
PROJECT = "demo"
NODE = "mm5"

# Stands in for Claude Code on the node: runs the SessionStart and PreToolUse hooks of --settings, performs the calls
# of its next planned turn that the hooks allow (Write writes, Bash runs) and prints the turn's report as the
# structured output of its result line.
_NODE_CLI = r'''
import json, os, subprocess, sys, time
argv = sys.argv[1:]
settings = json.loads(argv[argv.index("--settings") + 1]) if "--settings" in argv else {}
hooks = settings.get("hooks", {})
prompt = sys.stdin.read()
log = open(LOG, "a")

def note(kind, **kw):
    log.write(json.dumps({"kind": kind, **kw}) + "\n")
    log.flush()

def out(obj):
    print(json.dumps(obj), flush=True)

def run_hooks(event, payload):
    return [subprocess.run(h["command"], shell=True, input=json.dumps(payload), capture_output=True, text=True)
            for group in hooks.get(event, []) for h in group["hooks"]]

session = argv[argv.index("--resume") + 1] if "--resume" in argv else "node-session-1"
plan_path = PLAN
turns = json.load(open(plan_path))
counter = plan_path + ".n"
n = int(open(counter).read()) if os.path.exists(counter) else 0
open(counter, "w").write(str(n + 1))
note("start", cwd=os.getcwd(), prompt=prompt, argv=argv, session=session, turn=n)
run_hooks("SessionStart", {"hook_event_name": "SessionStart", "session_id": session})
out({"type": "system", "subtype": "init", "session_id": session})
for call in turns[n]["calls"]:
    denied, stop = None, False
    payload = {"hook_event_name": "PreToolUse", "tool_name": call["tool"], "tool_input": call["args"]}
    for reply in run_hooks("PreToolUse", payload):
        if reply.returncode == 2:
            denied = reply.stderr.strip() or "exit 2"
            continue
        try:
            body = json.loads(reply.stdout)
        except ValueError:
            continue
        if body.get("hookSpecificOutput", {}).get("permissionDecision") == "deny":
            denied = body["hookSpecificOutput"].get("permissionDecisionReason", "")
        stop = stop or body.get("continue") is False
    if denied is None:
        note("ran", tool=call["tool"], args=call["args"])
        if call["tool"] == "Write":
            open(call["args"]["file_path"], "w").write(call["args"]["content"])
        elif call["tool"] == "Bash":
            subprocess.run(call["args"]["command"], shell=True, check=True, capture_output=True)
    else:
        note("denied", tool=call["tool"], reason=denied)
    if stop:
        time.sleep(30)
out({"type": "result", "subtype": "success", "session_id": session, "result": "done",
     "structured_output": turns[n]["report"]})
'''

REPORT = {"status": "done", "summary": "divide rejects zero", "test_evidence": "red: test_zero FAILED; green: 3 passed",
          "change_kind": "fix", "change_rationale": "divide accepted a zero divisor"}


def git(cwd: Path, *args: str) -> str:
    return subprocess.run(["git", *args], cwd=cwd, check=True, capture_output=True, text=True).stdout.strip()


def write_and_commit(path: str, content: str, message: str) -> list[dict[str, Any]]:
    return [
        {"tool": "Write", "args": {"file_path": path, "content": content}},
        {"tool": "Bash", "args": {"command": f"git add -A && git -c user.email=n@example.invalid -c user.name=node "
                                             f"commit -qm '{message}'"}},
    ]


def host_workdir(outcome: Any) -> Path:
    return Path(outcome.messages[0].split("Workdir: ", 1)[1].splitlines()[0])


def host_log(outcome: Any, n: int) -> list[str]:
    # The task branch in this host's worktree: the node never pushes, its commits come back in a bundle.
    return git(host_workdir(outcome), "log", "--format=%s", f"-{n}").splitlines()


class AllowExcept:
    def __init__(self, deferred: frozenset[str] = frozenset()) -> None:
        self.deferred = deferred
        self.asked: list[str] = []

    def check(self, tool_name: str, args: dict[str, Any]) -> PermissionDecision:
        self.asked.append(tool_name)
        if tool_name in self.deferred:
            return PermissionDecision(action="defer", reason=f"{tool_name} asks a person")
        return PermissionDecision(action="allow", reason="allowed")


class PassingReviewer:
    # Reviews on this host: records what the task's local worktree held when it was asked.
    executor_id = "code-reviewer"

    def __init__(self) -> None:
        self.seen: list[dict[str, str]] = []

    def check_launch(self, caps: Any, workdir: Path) -> PermissionDecision:
        return PermissionDecision(action="allow")

    async def review(self, request: Any, caps: Any, slot: Any = None) -> dict[str, Any]:
        self.seen.append({"workdir": str(request.workdir), "calc": (Path(request.workdir) / "calc.py").read_text()})
        return {"verdict": "pass", "summary": "zero is rejected", "blocking": []}

    def format_review(self, review: Any) -> str:
        return f"verdict={review['verdict']}"


class NodeWorld:
    # A bare origin, a node clone with a writable Runner daemon behind a relay hub, and this host's checkout where the
    # SDE keeps the task's worktree.
    def __init__(self, root: Path, *, origin: Path | None = None) -> None:
        self.root = root
        self.origin = origin or root / "origin.git"
        if origin is None:
            seed = root / "seed"
            seed.mkdir()
            git(seed, "init", "-q", "-b", "main")
            (seed / "calc.py").write_text("def divide(a, b):\n    return a / b\n")
            git(seed, "add", "-A")
            git(seed, "-c", "user.email=s@example.invalid", "-c", "user.name=seed", "commit", "-qm", "base")
            git(root, "clone", "-q", "--bare", str(seed), str(self.origin))
        self.node_checkout = root / "node" / "demo"
        self.host_checkout = root / "host" / "demo"
        for checkout in (self.node_checkout, self.host_checkout):
            checkout.parent.mkdir(parents=True)
            git(checkout.parent, "-c", "maintenance.auto=false", "clone", "-q", str(self.origin), checkout.name)
            git(checkout, "config", "user.email", "h@example.invalid")
            git(checkout, "config", "user.name", "host")
        self.plan = root / "plan.json"
        self.log = root / "node-cli.jsonl"
        cli = root / "bin" / "claude"
        cli.parent.mkdir()
        # The node passes the CLI only its allowlisted environment, so the fake finds its files from its own text.
        cli.write_text(f"#!{sys.executable}\nLOG = {str(self.log)!r}\nPLAN = {str(self.plan)!r}\n{_NODE_CLI}",
                       encoding="utf-8")
        cli.chmod(0o755)
        self.daemon = RunnerDaemon(
            RunnerConfig(
                runner_id=NODE, max_concurrent=2, worktree_backend="git", interactive_surface="none",
                readonly_only=False,
                namespaces={"hb": NamespacePolicy(namespace="hb", prefix="hb", allowed_callers=("hibernaut",))},
                projects={PROJECT: ProjectCheckout(project_key=PROJECT, checkout_path=self.node_checkout)},
                state_dir=root / "node-state", logs_dir=root / "node-logs",
            ),
            drivers={"sde": worker_driver("sde", cli="claude", command=str(cli))},
            tool_guard=workspace_write_refusal,
        )
        self.affinity = WorkspaceAffinityStore(root / "affinity.db")
        self.hub = RunnerRelayHub(shared_token=TOKEN, affinity=self.affinity, heartbeat_seconds=10.0)
        self.url = ""
        self.agent: RunnerRelayAgent | None = None
        self.db = SQLiteDatabase(":memory:")
        self.workspaces = SQLiteWorkspaceStore(self.db)
        self.node_workspaces = SQLiteNodeWorkspaceStore(self.db)
        self.hub.on_workspace_write = NodeWorkspaceReclaimer(
            store=self.node_workspaces, runner=self.hub, target_for=lambda project: None).register_write

    def set_plan(self, *turns: dict[str, Any]) -> None:
        self.plan.write_text(json.dumps(list(turns)))
        Path(f"{self.plan}.n").unlink(missing_ok=True)

    def node_calls(self) -> list[dict[str, Any]]:
        if not self.log.exists():
            return []
        return [json.loads(line) for line in self.log.read_text().splitlines()]

    async def start(self) -> None:
        host, port = await self.hub.start("127.0.0.1", 0)
        self.url = f"ws://{host}:{port}/ws/runner"
        await self.connect()

    async def connect(self) -> None:
        self.agent = RunnerRelayAgent(daemon=self.daemon, hub_url=self.url, token=TOKEN)
        await self.agent.start()
        await self.agent.wait_connected()

    async def disconnect(self) -> None:
        if self.agent is not None:
            await self.agent.stop()
            self.agent = None
            # The client has closed; wait until the hub observes EOF before exercising offline routing.
            async with asyncio.timeout(10):
                while self.hub.registry.list_online():
                    await asyncio.sleep(0.01)

    async def close(self) -> None:
        await self.disconnect()
        await self.hub.stop()
        self.daemon.close()
        self.affinity.close()
        self.db.close()

    def remote(self, *, bash: BashPolicy = "policy", node_wait_seconds: float = 2.0) -> RemoteDevelopment:
        return RemoteDevelopment(runner=self.hub, executor_id="sde", project_key=PROJECT, timeout_seconds=60.0,
                                 node_wait_seconds=node_wait_seconds, bash=bash, ledger=self.node_workspaces)

    def sde(self, remote: RemoteDevelopment, delivery: PRDelivery | None = None,
            reviewer: PassingReviewer | None = None) -> SDEExecutor:
        worktrees = OrcaWorktreeManager(workspace_store=self.workspaces, session_store=SQLiteSessionStoreAdapter(self.db),
                                        backend="git")
        return SDEExecutor(
            profile=ClaudeCodeProfile(name="sde"), options=SDEOptions(review=reviewer is not None), reviewer=reviewer,
            worktree_manager=worktrees, inbox_checkout_map={INBOX: self.host_checkout},
            tasks=SQLiteTaskMetadataStore(self.db), remote=remote, delivery=delivery,
        )


def caps(permissions: Any) -> Mock:
    c = Mock(permissions=permissions)
    c.is_interrupted.return_value = False
    c.memory.load_baseline.return_value = {}
    return c


def task(text: str = "divide must reject a zero divisor", key: str = "github:o/demo#7") -> Event:
    return Event(inbox_id=INBOX, source="test", external_id=f"e-{text}-{key}", payload={"text": text},
                 correlation_key=key)


def answer(outcome: Suspend, **payload: Any) -> tuple[list[Event], SessionRef]:
    session = SessionRef(session_id=outcome.session_id or "", inbox_id=INBOX, correlation_key="github:o/demo#7",
                         executor_id="sde", executor_session_id=outcome.executor_session_id, status="suspended",
                         checkpoint=outcome.session_checkpoint, pending_request_id=outcome.request_id)
    event = Event(inbox_id=INBOX, source="test", external_id=f"a-{outcome.request_id}",
                  payload={"approval_request_id": outcome.request_id, **payload}, correlation_key="github:o/demo#7")
    return [event], session


def timer_wake(outcome: Suspend) -> tuple[list[Event], SessionRef]:
    # The follow-up timer firing on a timed Suspend.
    events, session = answer(outcome)
    wake = Event(inbox_id=events[0].inbox_id, source="timer:follow_up", external_id=f"t-{outcome.request_id}",
                 payload={"event_type": "suspend.elapsed", "approval_request_id": outcome.request_id},
                 correlation_key=events[0].correlation_key)
    return [wake], session


def temp_root() -> tempfile.TemporaryDirectory[str]:
    return tempfile.TemporaryDirectory(prefix="sde_on_node_")
