import json
from types import SimpleNamespace

from agent_runtime.adapters.storage_sqlite import (
    SQLiteDatabase, SQLiteDeliveryStore, SQLiteInboxAdapter, SQLiteLeaseLockAdapter, SQLiteOutboxAdapter,
    SQLiteSessionStoreAdapter, SQLiteTimerAdapter, SQLiteWorkspaceStore,
)
from agent_runtime.app.main import attach_switchboard
from agent_runtime.core.models import Suspend
from agent_runtime.engine.handler import EventHandler
from agent_runtime.engine.scheduler import TimerScheduler
from agent_runtime.engine.worker import AgentWorker
from tests.support.fakes import InMemoryMemoryStore
from tests.support.sde_delivery import PASS, SDEDeliveryCase, dev, event
from tests.support.switchboard_support import make_harness, send_github


class PRWakeCase(SDEDeliveryCase):
    def setUp(self):
        super().setUp()
        self.hub = make_harness(github={"require_label": "hibernaut"})
        self.addCleanup(self.hub.close)
        self.now = 100.0
        self.boot()
        self.set_plan(sde=[dev({"calc.py": "x = 1\n"})], reviewer=[PASS])
        self.inbox.append(event(self.payload(), key="task:from-an-issue"))

    def boot(self):
        self.db = SQLiteDatabase(self.root / "runtime.db")
        self.addCleanup(self.db.close)
        self.store = SQLiteDeliveryStore(self.db)
        self.workspaces = SQLiteWorkspaceStore(self.db)
        self.inbox, self.outbox = SQLiteInboxAdapter(self.db), SQLiteOutboxAdapter(self.db)
        self.sessions = SQLiteSessionStoreAdapter(self.db)
        self.lock, timers = SQLiteLeaseLockAdapter(self.db), SQLiteTimerAdapter(self.db)
        self.scheduler = TimerScheduler(inbox=self.inbox, timers=timers)
        handler = EventHandler(self.inbox)
        handler.reserve_approvals(lambda _: {"authorized-human"})
        attach_switchboard(SimpleNamespace(handler=handler, db=self.db), self.hub.board, "hibernaut")
        self.publisher = self.delivery(auto_merge=True, ci_timeout_seconds=600,
                                       sleep=lambda _: self.fail("delivery held a worker while waiting"))
        self.publisher._clock = lambda: self.now
        self.worker = AgentWorker(worker_id="w", inbox=self.inbox, outbox=self.outbox, lock=self.lock,
                                  timers=timers, sessions=self.sessions, memory=InMemoryMemoryStore(),
                                  permissions=self.caps.permissions, executor=self.executor(delivery=self.publisher))

    def github(self, **changes):
        self.state_file.write_text(json.dumps({**self.gh_state(), **changes}))

    def webhook(self, *, kind="check_run", number=1, repo="O/R", head=None, delivery="one"):
        head = head or self.remote_head("hb/task-1")
        if kind == "pull_request_review":
            payload = {"action": "submitted", "pull_request": {"number": number}, "review": {
                "id": 19, "commit_id": head, "body": "approved", "state": "APPROVED", "user": {"type": "User"}}}
        else:
            payload = {"action": "completed", kind: {"head_sha": head, "pull_requests": [{"number": number}]}}
        status, response = send_github(self.hub.url, {**payload, "repository": {"full_name": repo}},
                                       event=kind, delivery=delivery)
        assert status == 202, response
        self.hub.board.worker.run_once()
        return response["status"]

    async def start_wait(self):
        self.github(checks=[{"name": "gate", "bucket": "pending"}])
        [report] = await self.worker.process_inbox("proj:x")
        assert isinstance(report.outcome, Suspend)
        assert report.outcome.resume_after_seconds == 600
        assert self.lock.acquire("proj:x", "other", 30)
        self.lock.release("proj:x", "other")
        assert not self.outbox.fetch_pending()
        return report
