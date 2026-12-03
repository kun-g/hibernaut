from __future__ import annotations

import asyncio
import json
import time
from pathlib import Path
from typing import Any

from agent_runtime.adapters.channels.mcp_server import MCPServerAdapter
from agent_runtime.adapters.executor_cli import CommandResult, OrcaWorktreeManager
from agent_runtime.adapters.executor_cli.node_reclaim import NodeReclaimTarget, NodeWorkspaceReclaimer
from agent_runtime.adapters.executor_cli.worktree import _default_runner
from agent_runtime.adapters.storage_sqlite import (
    SQLiteInboxAdapter,
    SQLiteOutboxAdapter,
    SQLiteSessionStoreAdapter,
)
from agent_runtime.adapters.storage_sqlite.deliveries import SQLiteDeliveryStore
from agent_runtime.adapters.storage_sqlite.usage import SQLiteWorkUsage
from agent_runtime.core.models import SessionRef, Suspend
from agent_runtime.engine.handler import EventHandler
from runner.worktree import WorkspaceRecord
from tests.support.fakes import InMemoryLock
from tests.support.sde_on_node import INBOX, PROJECT, AllowExcept, NodeWorld, caps, git, task, write_and_commit

KEY = "github:o/demo#7"
FIXED = "def divide(a, b):\n    if b == 0:\n        raise ValueError('b')\n    return a / b\n"
REF = f"refs/hb-abandoned/{'mm5'}/hb/issue-7"


def _no_prs(cmd: list[str], cwd: Path) -> CommandResult:
    # gh is never called for real: the task's branch has no PR.
    if cmd[0] == "gh":
        return CommandResult(returncode=0, stdout="[]", stderr="")
    return _default_runner(cmd, cwd)


class ReclaimWorld:
    # A node world whose SDE task stopped in the middle of a turn: on the node its worktree holds a commit no remote
    # has and a file nobody committed, the only copies of either. The host side has what the triggers need: an MCP
    # adapter (abandon, close) and the reclaimer they hand the node's workspace to.
    def __init__(self, root: Path) -> None:
        self.world = NodeWorld(root)
        self.sessions = SQLiteSessionStoreAdapter(self.world.db)
        self.deliveries = SQLiteDeliveryStore(self.world.db)
        self.usage = SQLiteWorkUsage(self.world.db)
        self.outbox = SQLiteOutboxAdapter(self.world.db)
        self.manager = OrcaWorktreeManager(workspace_store=self.world.workspaces, session_store=self.sessions,
                                           backend="git", runner=_no_prs, usage=self.usage.blockers)
        self.logged: list[str] = []
        self.reclaimer = NodeWorkspaceReclaimer(
            store=self.world.node_workspaces, runner=self.world.hub,
            target_for=lambda key: NodeReclaimTarget(self.world.host_checkout, "origin") if key == PROJECT else None,
            log=self.logged.append,
        )
        self.world.hub.on_node_online = self.reclaimer.node_online
        self.mcp = MCPServerAdapter(
            handler=EventHandler(inbox=SQLiteInboxAdapter(self.world.db)), sessions=self.sessions,
            workspaces=self.world.workspaces, lock=InMemoryLock(), worktree_manager=self.manager,
            outbox=self.outbox, deliveries=self.deliveries, usage=self.usage, node_reclaim=self.reclaimer,
        )
        self.suspended: Suspend | None = None

    async def start(self) -> None:
        await self.world.start()

    async def close(self) -> None:
        await self.world.close()

    async def stop_mid_turn(self) -> Path:
        # Bash waits for a person (runner.sde.bash = "defer"): the Write ran on the node, the commit did not.
        self.world.set_plan({"calls": write_and_commit("calc.py", FIXED, "reject zero"),
                             "report": {"status": "done", "summary": "", "test_evidence": "", "change_kind": "fix",
                                        "change_rationale": ""}})
        sde = self.world.sde(self.world.remote(bash="defer"))
        outcome = await sde.execute([task(key=KEY)], None, caps(AllowExcept()))
        assert isinstance(outcome, Suspend), outcome
        self.suspended = outcome
        node = self.node_record()
        assert node is not None
        workdir = node.workdir
        # Then someone committed on the node and left another file behind, as a stopped turn can.
        git(workdir, "add", "-A")
        git(workdir, "-c", "user.email=n@example.invalid", "-c", "user.name=node", "commit", "-qm", "reject zero")
        (workdir / "notes.txt").write_text("left behind\n")
        self.sessions.save(SessionRef(session_id=outcome.session_id or "", inbox_id=INBOX, correlation_key=KEY,
                                      work_key=KEY, executor_id="sde", status="suspended",
                                      checkpoint=outcome.session_checkpoint,
                                      pending_request_id=outcome.request_id))
        return workdir

    def node_record(self) -> WorkspaceRecord | None:
        return self.world.daemon.worktrees.get_record(namespace="hb", project_key=PROJECT, owner_scope=INBOX,
                                                      work_key=KEY)

    def call(self, name: str, **arguments: Any) -> dict[str, Any]:
        reply = self.mcp.handle_rpc({"jsonrpc": "2.0", "id": 1, "method": "tools/call",
                                     "params": {"name": name, "arguments": arguments}})
        assert reply is not None
        assert "result" in reply, reply
        return reply["result"]["structuredContent"]

    def node_workspaces(self) -> list[dict[str, Any]]:
        return self.call("hibernaut_list_workspaces")["node_workspaces"]

    def kept(self, path: str, ref: str = REF) -> str:
        return git(self.world.host_checkout, "show", f"{ref}:{path}")

    async def wait_reclaimed(self, timeout: float = 15.0) -> None:
        deadline = time.monotonic() + timeout
        while self.node_workspaces():
            if time.monotonic() > deadline:
                raise AssertionError(f"still on the node: {json.dumps(self.node_workspaces())}")
            await asyncio.sleep(0.05)
