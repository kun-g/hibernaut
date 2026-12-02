import json
from pathlib import Path

from agent_runtime.adapters.channels.mcp_server import MCPServerAdapter
from agent_runtime.adapters.delivery import DeliveryConfig, DeliveryRecord
from agent_runtime.adapters.executor_cli import CommandResult, OrcaWorktreeManager
from agent_runtime.adapters.executor_cli.look_around_triage import LookAroundTriage
from agent_runtime.adapters.executor_cli.reclaim_sweep import SweepTarget
from agent_runtime.adapters.executor_cli.worktree import _default_runner
from agent_runtime.adapters.storage_sqlite import (
    SQLiteInboxAdapter,
    SQLiteOutboxAdapter,
    SQLiteSessionStoreAdapter,
    SQLiteWorkUsage,
)
from agent_runtime.adapters.storage_sqlite.workspaces import SQLiteWorkspaceStore
from agent_runtime.core.models import SessionRef
from agent_runtime.engine.handler import EventHandler
from tests.support.fakes import InMemoryLock
from tests.support.pr_delivery import DeliveryCase, git

INBOX = "proj:hibernaut"
REPO = "o/r"


def drive_key(event: str, file_id: str) -> str:
    # How a Drive task reaches a project's developer: forwarded from the person's inbox, its origin key last.
    return f"forward:user:main:{event}:gdrive:{file_id}"


class TriageCase(DeliveryCase):
    # A project checkout with task worktrees made the way Hibernaut makes them, and the operator's MCP entrances
    # (close a session, abandon a delivery, reclaim a worktree) the look-around acts through.
    def setUp(self):
        super().setUp()
        self.primary = self.clone("primary", None)
        self.workspaces = SQLiteWorkspaceStore(self.db)
        self.sessions = SQLiteSessionStoreAdapter(self.db)
        self.usage = SQLiteWorkUsage(self.db)
        self.inbox = SQLiteInboxAdapter(self.db)
        self.outbox = SQLiteOutboxAdapter(self.db)
        self.deliveries = self.store
        # (branch, state) -> the PRs gh lists; none by default.
        self.prs: dict[tuple[str, str], list[dict[str, object]]] = {}
        self.commands: list[list[str]] = []

    def runner(self, cmd, cwd):
        self.commands.append(list(cmd))
        if cmd[0] == "gh":
            branch, state = cmd[cmd.index("--head") + 1], cmd[cmd.index("--state") + 1]
            return CommandResult(0, json.dumps(self.prs.get((branch, state), [])), "")
        return _default_runner(cmd, cwd)

    def manager(self):
        return OrcaWorktreeManager(workspace_store=self.workspaces, session_store=self.sessions, backend="git",
                                   runner=self.runner, usage=self.usage.blockers)

    def mcp(self):
        return MCPServerAdapter(handler=EventHandler(inbox=self.inbox), sessions=self.sessions,
                                workspaces=self.workspaces, lock=InMemoryLock(), worktree_manager=self.manager(),
                                outbox=self.outbox, deliveries=self.deliveries, usage=self.usage)

    def target_for(self, record):
        if Path(record.repo_checkout).resolve() != self.primary.resolve():
            return None
        return SweepTarget(manager=self.manager(), delivery=DeliveryConfig(repo=REPO), inbox_id=INBOX)

    def triage(self):
        return LookAroundTriage(workspaces=self.workspaces, deliveries=self.deliveries, sessions=self.sessions,
                                target_for=self.target_for, activity=self.usage.activity, call=self.mcp().call_tool,
                                runner=self.runner)

    def workspace(self, name, work_key, *, session="active"):
        # A task worktree off main, with the developer session the task left behind.
        wt = self.root / f"hb-{name}"
        branch = f"hb/{name}"
        git(self.primary, "worktree", "add", "-q", "-b", branch, str(wt), "origin/main")
        self.workspaces.reserve_creating(work_key=work_key, repo_checkout=str(self.primary), workdir=str(wt),
                                         branch=branch)
        self.workspaces.mark_ready(work_key, workdir=str(wt), branch=branch)
        if session:
            self.sessions.save(SessionRef(session_id=f"dev-{name}", inbox_id=INBOX, correlation_key=work_key,
                                          work_key=work_key, status=session))
        return wt

    def commit(self, wt, files, message="work"):
        for rel, text in files.items():
            path = wt / rel
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(text)
        git(wt, "add", "-A")
        git(wt, "commit", "-qm", message)
        return git(wt, "rev-parse", "HEAD")

    def merged(self, work_key, number, repo=REPO):
        url = f"https://github.com/{repo}/pull/{number}"
        self.deliveries.save(work_key, {"state": "merged", "pr_url": url, "pr_number": number})
        return url

    def record(self, work_key):
        return DeliveryRecord.from_dict(self.deliveries.get(work_key))

    def pushes(self):
        return [c for c in self.commands if c[:2] == ["git", "push"]]

    def ref(self, branch):
        return git(self.primary, "for-each-ref", "--format=%(objectname)", f"refs/hb-abandoned/{branch}")
