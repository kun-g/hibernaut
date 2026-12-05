import asyncio
import json
import sys

from agent_runtime.adapters.storage_sqlite.deliveries import SQLiteDeliveryStore
from agent_runtime.app.config import parse_config
from agent_runtime.app.main import build_daemon_from_config
from agent_runtime.core.models import SessionRef
from tests.support.coder_reviewer import fake_command
from tests.support.collaboration_flow import HUB_TOKEN
from tests.support.steward_terminal import steward_cli_terminal

OPEN = "https://github.com/acme/x/pull/13"
ENDED = "https://github.com/acme/x/pull/14"


def fake_gh(tmp_path):
    # gh pr view <url> answers from prs.json; nothing else is asked.
    prs = tmp_path / "prs.json"
    prs.write_text(json.dumps({url: {"number": int(url.rsplit("/", 1)[1]), "title": f"task {url[-2:]}",
                                     "state": "OPEN", "mergeable": "CONFLICTING", "headRefOid": "h1"}
                               for url in (OPEN, ENDED)}))
    script = tmp_path / "fake_gh.py"
    script.write_text(
        "import json, sys\n"
        f"prs = json.load(open({str(prs)!r}))\n"
        "args = sys.argv[1:]\n"
        "if args[:2] == ['pr', 'view'] and args[2] in prs:\n"
        "    print(json.dumps(prs[args[2]]))\n"
        "elif args[:2] == ['run', 'list']:\n"
        "    print('[]')\n"
        "else:\n"
        "    sys.exit(1)\n")
    gh = tmp_path / "gh"
    gh.write_text(f'#!/bin/sh\nexec "{sys.executable}" "{script}" "$@"\n')
    gh.chmod(0o700)
    return str(gh)


def config(tmp_path, home, checkout, tiers):
    return {
        "runtime": {"db_path": str(tmp_path / "hb.db"), "memory_root": str(tmp_path / "memory"),
                    "default_agent": "chief", "worktree_sweep_interval_seconds": 0,
                    "inbox_bindings": [{"pattern": "user:main", "default_agent": "chief", "agents": ["chief"],
                                        "workdir": str(home), "checkout_access": "readonly"}]},
        "launchers": {"fake": {"command": fake_command(tmp_path)}},
        "executors": {"claude-code": {"launcher": "fake"}},
        "agents": {"chief": {"role": "steward", "executor": "claude-code"},
                   "front": {"role": "steward", "executor": "claude-code"},
                   "sde": {"role": "sde", "executor": "claude-code", "review": False, "interactive": False}},
        "projects": {
            "x": {"repo": "acme/x", "checkout": str(checkout), "worktree_backend": "git", "terminal_backend": "none",
                  "inbox_id": ["proj:x", "proj:x:.+"], "default_agent": "sde",
                  "inbox_bindings": [{"pattern": "proj:x", "default_agent": "front", "agents": ["front"]},
                                     {"pattern": "proj:x:.+", "default_agent": "sde", "agents": ["sde"]}],
                  "delivery": {"gh_command": fake_gh(tmp_path)},
                  "permissions": tiers},
        },
        "collaboration": {"enabled": True, "hub": {"enabled": True, "listen_port": 0, "base_path": "/hub"},
                          "look_around_report_at": "00:00+00:00"},
        "timers": [{"name": "look-around", "inbox_id": "user:main", "interval_seconds": 600}],
    }


def look_around(tmp_path, monkeypatch, tiers):
    home, checkout = tmp_path / "home", tmp_path / "checkout"
    home.mkdir()
    checkout.mkdir()
    plan = tmp_path / "plan.json"
    plan.write_text(json.dumps({"steward": [{"output": {"suggestions": []}}] * 6}))
    monkeypatch.setenv("FAKE_PLAN", str(plan))
    monkeypatch.setenv("FAKE_CLAUDE_LOG", str(tmp_path / "calls.jsonl"))
    monkeypatch.setenv("HIBERNAUT_COLLABORATION_TOKEN", HUB_TOKEN)
    with steward_cli_terminal(tmp_path):
        daemon = build_daemon_from_config(parse_config(config(tmp_path, home, checkout, tiers), base_dir=tmp_path))
    store = SQLiteDeliveryStore(daemon.db)
    # Two PRs Hibernaut opened that conflict now: one whose developer session is still open and idle, one whose
    # task ended.
    store.save("proj:x:c/hb-task-13", {"state": "pr_open", "pr_url": OPEN, "pr_number": 13})
    store.save("proj:x:e/hb-task-14", {"state": "pr_open", "pr_url": ENDED, "pr_number": 14})
    daemon.sessions.save(SessionRef(session_id="sess-c", inbox_id="proj:x:c", executor_id="sde",
                                    correlation_key="github:acme/x#13", work_key="hb-task-13"))

    async def run():
        stop = asyncio.Event()
        daemon.pool.bind(asyncio.get_running_loop())
        pool = asyncio.create_task(daemon.pool.run_forever(stop))
        try:
            timer, = daemon.timers.fetch_due("2099-01-01T00:00:00+00:00")
            assert daemon.scheduler.tick(timer.due_at) == 1
            await daemon.pool.wait_until_idle(30)
        finally:
            stop.set()
            await pool

    asyncio.run(run())
    return daemon


def test_allowed_conflicts_go_out_and_the_morning_report_lists_them(tmp_path, monkeypatch):
    daemon = look_around(tmp_path, monkeypatch, {"allow": ["look_around.conflict"]})
    try:
        sent = {e.external_id: e for e in daemon.inbox.list_events(limit=100) if e.source == "look-around"}
        assert set(sent) == {f"conflict:{OPEN}@h1", f"conflict:{ENDED}@h1"}
        # The open task gets its follow-up past the Steward; the ended one is new work for the Steward to open.
        idle = sent[f"conflict:{OPEN}@h1"]
        assert (idle.inbox_id, idle.correlation_key, idle.payload["for_task"]) == (
            "proj:x:c", "github:acme/x#13", "github:acme/x#13")
        ended = sent[f"conflict:{ENDED}@h1"]
        assert (ended.inbox_id, ended.correlation_key) == ("proj:x", "look-around:conflict:proj:x:e/hb-task-14")
        [report] = [m for m in daemon.outbox.fetch_pending(limit=100) if m.content.startswith("巡视报告 ")]
        listed = report.content.split("已派出（巡视自己找到的跟进）：\n", 1)[1].split("\n要你定", 1)[0]
        assert f"合并冲突：PR #13 task 13 → 投到 proj:x:c（原任务 proj:x:c/hb-task-13；{OPEN}）" in listed
        assert f"合并冲突：PR #14 task 14 → 投到 proj:x（原任务 proj:x:e/hb-task-14；{ENDED}）" in listed
    finally:
        daemon.close()


def test_without_the_table_they_are_suggestions_and_nothing_goes_out(tmp_path, monkeypatch):
    daemon = look_around(tmp_path, monkeypatch, {})
    try:
        assert [e for e in daemon.inbox.list_events(limit=100) if e.source == "look-around"] == []
        [report] = [m for m in daemon.outbox.fetch_pending(limit=100) if m.content.startswith("巡视报告 ")]
        assert "已派出" not in report.content
        others = report.content.split("其他建议：\n", 1)[1]
        assert "x 合并冲突：PR #13 task 13：" in others and "look_around.conflict 设为 allow" in others
    finally:
        daemon.close()
