import asyncio
import json
from urllib.request import urlopen

from agent_runtime.app.config import parse_config
from agent_runtime.app.main import build_daemon_from_config
from tests.support.coder_reviewer import fake_command
from tests.support.collaboration_flow import HUB_TOKEN, hub_call
from tests.support.jsonl import read_jsonl
from tests.support.steward_terminal import steward_cli_terminal


def test_configured_steward_checks_read_only_and_publishes_only_to_hub(tmp_path, monkeypatch):
    home = tmp_path / "home"
    home.mkdir()
    raw = {
        "runtime": {"db_path": str(tmp_path / "hb.db"), "memory_root": str(tmp_path / "memory"),
                    "default_agent": "chief", "inbox_bindings": [{"pattern": "user:main", "default_agent": "chief",
                    "agents": ["chief"], "workdir": str(home), "checkout_access": "readonly"}]},
        "launchers": {"fake": {"command": fake_command(tmp_path)}},
        "executors": {"claude-code": {"launcher": "fake"}},
        "agents": {"chief": {"role": "steward", "executor": "claude-code"}},
        # Due all day long, so the first look-around of the day takes the report.
        "collaboration": {"enabled": True, "hub": {"enabled": True, "listen_port": 0, "base_path": "/hub"},
                          "look_around_report_at": "00:00+00:00"},
        "timers": [{"name": "look-around", "inbox_id": "user:main", "interval_seconds": 600}],
    }
    forbidden = ["write_memory", "memory_propose_write", "forward_to_inbox", "dokploy", "create_repo", "Bash"]
    candidates = [{"title": f"检查记录 {i}", "detail": "复核该任务最近的失败原因。"} for i in range(6)]
    step = {"calls": [{"tool": "runtime_status"}, *({"tool": name} for name in forbidden)],
            "output": {"suggestions": candidates}}
    plan, log = tmp_path / "plan.json", tmp_path / "calls.jsonl"
    plan.write_text(json.dumps({"steward": [{"output": {"suggestions": []}}, step, step, step]}))
    monkeypatch.setenv("FAKE_PLAN", str(plan))
    monkeypatch.setenv("FAKE_CLAUDE_LOG", str(log))
    monkeypatch.setenv("HIBERNAUT_COLLABORATION_TOKEN", HUB_TOKEN)
    with steward_cli_terminal(tmp_path):
        daemon = build_daemon_from_config(parse_config(raw, base_dir=tmp_path))

    async def run():
        stop = asyncio.Event()
        daemon.pool.bind(asyncio.get_running_loop())
        pool = asyncio.create_task(daemon.pool.run_forever(stop))

        async def tick():
            timer, = daemon.timers.fetch_due("2099-01-01T00:00:00+00:00")
            assert daemon.scheduler.tick(timer.due_at) == 1
            await daemon.pool.wait_until_idle(15)
            # Nothing but the one morning report, to where approvals go.
            for message in daemon.outbox.fetch_pending():
                assert message.inbox_id == "user:main" and message.metadata["notify_approver"] is True
                assert message.content.startswith("巡视报告 ")
            status, result = hub_call(daemon, "suggestions")
            assert status == 200
            return result["suggestions"]

        try:
            assert await tick() == []
            shown = await tick()
            assert [s["title"] for s in shown] == [c["title"] for c in candidates[:5]]
            assert await tick() == shown
            path = f"suggestions/{shown[0]['id']}/dismiss"
            assert hub_call(daemon, path, post=True, token="invalid")[0] == 401
            assert hub_call(daemon, path, post=True)[0] == 200
            assert await tick() == shown[1:]
            host, port = daemon.collaboration.hub_server.address
            with urlopen(f"http://{host}:{port}/hub/") as page:
                assert "定时检查建议" in page.read().decode()
            calls = [c for c in read_jsonl(log) if "tools" in c]
            assert len(calls) == 4
            for call in calls:
                assert call["tools"] == ["list_events", "list_sessions", "runtime_status"]
                argv = call["argv"]
                assert argv[argv.index("--tools") + 1] == ""
                assert {"--strict-mcp-config", "--disable-slash-commands", "--no-session-persistence"} <= set(argv)
                assert "--resume" not in argv
            assert [error for error, _ in calls[-1]["answers"]] == [False, *([True] * len(forbidden))]
            [report] = daemon.outbox.fetch_pending()
            assert report.content.endswith("：没有要你定的事。")
            events = daemon.inbox.list_events(inbox_id="user:main")
            assert len(events) == 4 and all(e.source == "timer:look-around" and e.status == "done" for e in events)
        finally:
            stop.set()
            await pool
            daemon.close()

    asyncio.run(run())
