import json
from datetime import UTC, datetime

from agent_runtime.adapters.executor_cli import CommandResult
from agent_runtime.adapters.executor_cli.look_around_followups import (
    FailedRun,
    FollowupKind,
    FollowupProject,
    LookAroundFollowups,
    followup_tool,
)
from agent_runtime.adapters.permissions import AutoModePermissionAdapter
from agent_runtime.adapters.permissions.security import PermissionTable, PermissionTier
from agent_runtime.adapters.storage_sqlite import SQLiteDatabase, SQLiteInboxAdapter, SQLiteSessionStoreAdapter
from agent_runtime.adapters.storage_sqlite.deliveries import SQLiteDeliveryStore
from agent_runtime.core.models import Event, InboxRoute, SessionRef
from agent_runtime.engine.intake import open_tasks

NOW = datetime(2026, 12, 4, 1, 0, tzinfo=UTC)
REPO = "acme/x"
MAIN = "proj:x"
FOLLOWUPS_BODY = "## Summary\nx\n\n## 跟进\n- 补一条重试的测试\n- README 里写上新开关\n\n## Test evidence (from the developer)\nok"


def pr_url(number: int) -> str:
    return f"https://github.com/{REPO}/pull/{number}"


class World:
    # One project with a Steward at proj:x and task inboxes below it; gh answers from self.prs and self.runs, and the
    # operator's ingest queues straight into the Event Inbox.
    def __init__(self, tiers: dict[FollowupKind, PermissionTier] | None = None) -> None:
        self.db = SQLiteDatabase(":memory:")
        self.deliveries = SQLiteDeliveryStore(self.db)
        self.sessions = SQLiteSessionStoreAdapter(self.db)
        self.inbox = SQLiteInboxAdapter(self.db)
        self.tiers = dict(tiers or {})
        # url -> what gh pr view returns
        self.prs: dict[str, dict[str, object]] = {}
        self.runs: list[dict[str, object]] = []
        self.failed: list[FailedRun] = []
        self.ingested: list[dict[str, object]] = []

    def runner(self, cmd, cwd):
        if cmd[1:3] == ["pr", "view"]:
            pr = self.prs.get(cmd[3])
            return CommandResult(0, json.dumps(pr), "") if pr is not None else CommandResult(1, "", "not found")
        if cmd[1:3] == ["run", "list"]:
            return CommandResult(0, json.dumps(self.runs), "")
        return CommandResult(1, "", f"unexpected {cmd}")

    def call(self, tool, args):
        assert tool == "hibernaut_ingest_event"
        self.ingested.append(args)
        event, duplicate = self.inbox.append(Event(
            inbox_id=args["inbox_id"], source=args["source"], external_id=args["external_id"],
            payload=args["payload"], correlation_key=args.get("correlation_key")))
        return {"event_id": event.event_id, "inbox_id": event.inbox_id, "duplicate": duplicate}

    @staticmethod
    def route(inbox_id):
        if inbox_id != MAIN and not inbox_id.startswith(f"{MAIN}:"):
            return None
        return InboxRoute(project="x", main_inbox=MAIN, entrance=inbox_id == MAIN)

    def project(self) -> FollowupProject:
        gate = AutoModePermissionAdapter().with_tables(
            PermissionTable({followup_tool(kind): tier for kind, tier in self.tiers.items()}))
        return FollowupProject(
            name="x", main_inbox=MAIN, repo=REPO, checkout="/nowhere", base_branch="main", gh="gh", gate=gate,
            owns=lambda inbox_id: self.route(inbox_id) is not None,
            holds_tasks=lambda inbox_id: inbox_id.startswith(f"{MAIN}:"))

    def followups(self) -> LookAroundFollowups:
        return LookAroundFollowups(
            projects=lambda: [self.project()], deliveries=self.deliveries, sessions=self.sessions,
            queued=self.inbox.list_queued, sent=self.inbox.inboxes_of, failed_runs=lambda _since: list(self.failed),
            open_task=lambda project, key: bool(open_tasks(project=project, routes=self.route, sessions=self.sessions,
                                                           inbox=self.inbox, key=key)),
            call=self.call, runner=self.runner, clock=lambda: NOW)

    # What Hibernaut's own work left behind.
    def merged(self, work_key: str, number: int, *, sha: str = "", body: str = FOLLOWUPS_BODY) -> str:
        url = pr_url(number)
        self.deliveries.save(work_key, {"state": "merged", "pr_url": url, "pr_number": number, "merge_sha": sha})
        self.prs[url] = {"number": number, "title": f"task {number}", "body": body, "state": "MERGED"}
        return url

    def open_pr(self, work_key: str, number: int, *, mergeable: str = "CONFLICTING", head: str = "h1") -> str:
        url = pr_url(number)
        self.deliveries.save(work_key, {"state": "pr_open", "pr_url": url, "pr_number": number})
        self.prs[url] = {"number": number, "title": f"task {number}", "state": "OPEN", "mergeable": mergeable,
                         "headRefOid": head}
        return url

    def ci(self, sha: str, conclusion: str = "failure", workflow: str = "CI") -> None:
        self.runs.insert(0, {"databaseId": len(self.runs) + 1, "headSha": sha, "status": "completed",
                             "conclusion": conclusion, "workflowName": workflow,
                             "url": f"https://github.com/{REPO}/actions/runs/{len(self.runs) + 1}"})

    def task(self, session_id: str, inbox_id: str, key: str, *, work_key: str | None = None, status: str = "active",
             parent: str | None = None) -> None:
        self.sessions.save(SessionRef(session_id=session_id, inbox_id=inbox_id, correlation_key=key,
                                      work_key=work_key or key, status=status, parent_session_id=parent))

    def fail(self, run_id: str, inbox_id: str, session_id: str, key: str) -> None:
        self.failed.append(FailedRun(run_id=run_id, inbox_id=inbox_id, session_id=session_id, key=key,
                                     error_kind="network", error="API Error: 502", title="给订单页加导出",
                                     request="订单页加一个导出 CSV 的按钮"))
