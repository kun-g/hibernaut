import asyncio
import json

import pytest

from agent_runtime.adapters.storage_sqlite.deliveries import SQLiteDeliveryStore
from agent_runtime.app.config import parse_config
from agent_runtime.app.main import build_daemon_from_config
from agent_runtime.core.models import QUESTION_SOURCE, Event, SessionRef
from tests.support.patrol_approvals import config, waiting
from tests.support.collaboration_flow import HUB_TOKEN
from tests.support.sde_executor import copy_base_clone, make_base_repo
from tests.support.steward_terminal import steward_cli_terminal


@pytest.mark.parametrize(("state", "entry"), [
    ("MERGED", "patrol"), ("CLOSED", "patrol"), ("OPEN", "patrol"), ("unavailable", "patrol"), ("MERGED", "steward"), ("OPEN", "steward"),
    ("MERGED", "digest_due"),
])
def test_delivery_approval_checks_the_pr_before_escalation(tmp_path, monkeypatch, state, entry):
    home, checkout = tmp_path / "home", tmp_path / "checkout"
    home.mkdir()
    copy_base_clone(make_base_repo(tmp_path), checkout)
    plan = tmp_path / "plan.json"
    answer = {"output": {"suggestions": [], "action": "escalate", "category": "改需求", "recommendation": "拒绝",
                         "impact": "需要用户决定", "message": "合并会扩大交付范围"}}
    plan.write_text(json.dumps({"steward": [answer, answer]}))
    monkeypatch.setenv("FAKE_PLAN", str(plan))
    monkeypatch.setenv("FAKE_CLAUDE_LOG", str(tmp_path / "calls.jsonl"))
    monkeypatch.setenv("HIBERNAUT_COLLABORATION_TOKEN", HUB_TOKEN)
    url = "https://github.com/acme/x/pull/90"
    log = tmp_path / "gh.log"
    gh = tmp_path / "gh"
    response = json.dumps({"state": state, "mergedAt": "2026-12-01T17:23:29Z" if state == "MERGED" else None})
    gh.write_text(f"#!/bin/sh\nprintf '%s\\n' \"$*\" >> '{log}'\nprintf '%s\\n' '{response}'\n")
    gh.chmod(0o755)
    data = config(tmp_path, home, checkout)
    data["projects"]["x"]["delivery"] = {"gh_command": str(gh), "auto_merge": True, "open_pr": True}
    with steward_cli_terminal(tmp_path):
        daemon = build_daemon_from_config(parse_config(data, base_dir=tmp_path))
    key, inbox, request = "pretest:release", "proj:x:sde", "req-90"
    store = SQLiteDeliveryStore(daemon.db)
    store.save(f"{inbox}/{key}", {"state": "pr_open", "pr_url": url, "pr_number": 90})
    daemon.sessions.save(SessionRef(session_id="s-90", work_key=key, inbox_id=inbox, executor_id="sde",
                                   status="suspended", pending_request_id=request, checkpoint=waiting(
                                       "delivery_pending", requirements="核实交付", reason="gh pr merge: not mergeable",
                                       work_key=key, question_escalated=entry != "steward", recommendation="拒绝",
                                       triage_log=["升级给你：合并会扩大交付范围"])))
    if entry != "steward":
        daemon.outbox.enqueue(inbox, "旧审批卡", {"kind": "approval_request", "approval_request_id": request},
                              not_before=None if entry == "digest_due" else "2099-01-01T00:00:00+00:00")

    async def patrol():
        daemon.pool.bind(asyncio.get_running_loop())
        stop = asyncio.Event()
        pool = asyncio.create_task(daemon.pool.run_forever(stop))
        try:
            if entry == "digest_due":
                assert await daemon.dispatcher.dispatch_once() == 0, "stale card reached channel before patrol"
                await daemon.pool.wait_until_idle(30)
            if entry == "steward":
                daemon.handler.queue(Event(inbox_id="proj:x", source=QUESTION_SOURCE, external_id=f"{request}:0",
                                           payload={"asker": "s-90", "request": request, "parents": [],
                                                    "dispatch_session": "", "brief": "合并前要核实交付范围",
                                                    "question": "是否重试合并？", "findings": ""}))
                await daemon.pool.wait_until_idle(30)
            timer, = daemon.timers.fetch_due("2099-01-01T00:00:00+00:00")
            daemon.scheduler.tick(timer.due_at)
            await daemon.pool.wait_until_idle(30)
        finally:
            stop.set()
            await pool

    try:
        asyncio.run(patrol())
        assert log.exists(), "PR state was never checked"
        assert log.read_text().splitlines().count(f"pr view {url} --json state,mergedAt") == (2 if state == "OPEN" and entry == "steward" else 1)
        messages = daemon.outbox.fetch_pending(now_iso="2099-01-01T00:00:00+00:00")
        report, = [m.content for m in messages if m.content.startswith("巡视报告")]
        if state in ("MERGED", "CLOSED"):
            assert daemon.sessions.find_by_request_id(request) is None
            assert any("任务结束" in m.content for m in messages)
            assert len([e for e in daemon.inbox.list_events(limit=100) if e.source == "agent:development_rejection"
                        and e.payload.get("approved") is False and e.status == "done"]) == 1
            assert "已处理" in report and url in report and "要你定：没有" in report
            assert not any(m.metadata.get("kind") == "approval_request" for m in messages)
        else:
            assert daemon.sessions.get("s-90").status == "suspended"
            assert any(m.metadata.get("kind") == "approval_request" for m in messages)
            assert "要你定：" in report and "合并会扩大交付范围" in report
    finally:
        daemon.close()
