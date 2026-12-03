import asyncio
import json

from agent_runtime.adapters.autonomous_protocol import AutonomousCheckpoint
from agent_runtime.adapters.executor_cli.sde import _State, escalation  # pyright: ignore[reportPrivateUsage]
from agent_runtime.app.config import parse_config
from agent_runtime.app.main import build_daemon_from_config
from agent_runtime.core.models import ADVICE_SOURCE, QUESTION_SOURCE, Event, ForwardSpec, SessionRef
from tests.support.coder_reviewer import fake_command
from tests.support.collaboration_flow import HUB_TOKEN
from tests.support.input_decision import DECISION
from tests.support.sde_executor import copy_base_clone, make_base_repo
from tests.support.steward_terminal import steward_cli_terminal

CARD = "[sde] review pending: still changes_requested after 3 round(s)\nApprove to retry with another fix round."


def config(tmp_path, home, checkout):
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
            # fruit: the task inbox's Steward dispatched it, before stuck approvals went to a dispatcher (11-30).
            "x": {"repo": "acme/x", "checkout": str(checkout), "worktree_backend": "git", "terminal_backend": "orca",
                  "inbox_id": ["proj:x", "proj:x:.+"], "default_agent": "sde",
                  "inbox_bindings": [{"pattern": "proj:x", "default_agent": "front", "agents": ["front"]},
                                     {"pattern": "proj:x:chat", "default_agent": "front", "agents": ["front"]},
                                     {"pattern": "proj:x:.+", "default_agent": "sde", "agents": ["sde"]}]},
            # hb229-mbp: the task runs in the project's only inbox, which has no Steward.
            "y": {"repo": "acme/y", "checkout": str(checkout), "worktree_backend": "git", "terminal_backend": "none",
                  "inbox_id": "proj:y", "default_agent": "sde"},
        },
        "collaboration": {"enabled": True, "hub": {"enabled": True, "listen_port": 0, "base_path": "/hub"},
                          "look_around_report_at": "00:00+00:00"},
        "timers": [{"name": "look-around", "inbox_id": "user:main", "interval_seconds": 600}],
    }


def waiting(stage, **fields):
    return _State(stage=stage, workdir="/w", base_ref="origin/main", **fields).dump()


def test_the_look_around_hands_approvals_nobody_took_up_to_a_dispatcher_and_reports_the_rest(tmp_path, monkeypatch):
    home = tmp_path / "home"
    home.mkdir()
    checkout = tmp_path / "checkout"
    copy_base_clone(make_base_repo(tmp_path), checkout)
    # One answer serves both: the look-around reads its suggestions, the dispatcher its handling.
    answer = {"output": {"suggestions": [], "action": "escalate", "category": "业务判断", "recommendation": "批准",
                         "message": "评审要的改动要改写 #303 的历史，结束返工要你定。"}}
    plan, log = tmp_path / "plan.json", tmp_path / "calls.jsonl"
    plan.write_text(json.dumps({"steward": [answer] * 6}))
    monkeypatch.setenv("FAKE_PLAN", str(plan))
    monkeypatch.setenv("FAKE_CLAUDE_LOG", str(log))
    monkeypatch.setenv("HIBERNAUT_COLLABORATION_TOKEN", HUB_TOKEN)
    with steward_cli_terminal(tmp_path):
        daemon = build_daemon_from_config(parse_config(config(tmp_path, home, checkout), base_dir=tmp_path))

    daemon.sessions.save(SessionRef(session_id="s-chat", inbox_id="proj:x", executor_id="front"))
    daemon.sessions.save(SessionRef(
        session_id="s-fruit", inbox_id="proj:x:rw-misc", executor_id="sde", status="suspended",
        work_key="feishu:thread:om_1", pending_request_id="req-fruit", parent_session_id="s-chat",
        updated_at="2026-11-30T18:50:09+00:00",
        checkpoint=waiting("review_pending", title="按原 #303 分支收敛字体交付", requirements="只交付字体改动",
                           reason="still changes_requested after 3 round(s)"),
        forward=ForwardSpec(target_inbox="proj:x:rw-misc", target_agent="sde", return_to="proj:x",
                            hop_count=1, forwarded_from="proj:x", parent_session_id="s-chat",
                            question_parents=("s-chat",))))
    # Forwarded before question_parents were kept: its parent may only have passed it on, so nobody is guessed.
    daemon.sessions.save(SessionRef(session_id="s-group", inbox_id="proj:x:chat", executor_id="front"))
    daemon.sessions.save(SessionRef(
        session_id="s-old", inbox_id="proj:x:old", executor_id="sde", status="suspended", work_key="gdrive:old",
        pending_request_id="req-old", parent_session_id="s-group", updated_at="2026-11-20T08:00:00+00:00",
        checkpoint=waiting("delivery_pending", title="旧的一单", requirements="旧需求", reason="gh pr merge failed"),
        forward=ForwardSpec(target_inbox="proj:x:old", target_agent="sde", hop_count=1, forwarded_from="proj:x:chat",
                            parent_session_id="s-group")))
    # Suspended a minute ago: its card may still be on the way, so it is left alone this round.
    daemon.sessions.save(SessionRef(
        session_id="s-fresh", inbox_id="proj:x:fresh", executor_id="sde", status="suspended", work_key="gdrive:fresh",
        pending_request_id="req-fresh",
        checkpoint=waiting("delivery_pending", title="刚挂起的一单", requirements="新需求", reason="gh pr merge failed"),
        forward=ForwardSpec(target_inbox="proj:x:fresh", target_agent="sde", hop_count=1, forwarded_from="proj:x",
                            parent_session_id="s-chat", question_parents=("s-chat",))))
    # The Steward answered when it suspended (so no card), and its advice failed to apply: still stuck, cardless.
    daemon.sessions.save(SessionRef(
        session_id="s-asked", inbox_id="proj:x:asked", executor_id="sde", status="suspended", work_key="gdrive:asked",
        pending_request_id="req-asked", correlation_key="feishu:thread:om_9", updated_at="2026-12-02T08:00:00+00:00",
        checkpoint=waiting("delivery_pending", title="答过仍卡着的一单", requirements="需求", reason="gh pr merge failed"),
        forward=ForwardSpec(target_inbox="proj:x:asked", target_agent="sde", hop_count=1, forwarded_from="proj:x",
                            parent_session_id="s-chat", question_parents=("s-chat",), reply_channel="feishu",
                            reply_target="oc_9")))
    done, _ = daemon.inbox.append(Event(inbox_id="proj:x", source=QUESTION_SOURCE, external_id="req-asked:0",
                                        payload={"request": "req-asked", "asker": "s-asked"}))
    daemon.inbox.mark_done([done.event_id])
    # Its dispatcher is gone from the routes now, but the advice it sent is being applied: it stays with that.
    daemon.sessions.save(SessionRef(
        session_id="s-moved", inbox_id="proj:x:moved", executor_id="sde", status="suspended", work_key="gdrive:moved",
        pending_request_id="req-moved", updated_at="2026-12-02T08:00:00+00:00",
        checkpoint=waiting("delivery_pending", title="正在应用答复的一单", requirements="需求", reason="gh pr merge failed"),
        forward=ForwardSpec(target_inbox="proj:x:moved", target_agent="sde", hop_count=1, forwarded_from="proj:x",
                            parent_session_id="s-gone", question_parents=("s-gone",))))
    daemon.inbox.append(Event(inbox_id="proj:x:moved", source=ADVICE_SOURCE, external_id="req-moved", payload={}))
    daemon.inbox.claim_pending("proj:x:moved")
    daemon.outbox.enqueue("proj:x:rw-misc", CARD, {"kind": "approval_request", "request_id": "req-fruit",
                                                    "approval_request_id": "req-fruit", "session_id": "s-fruit"})
    inner = waiting("needs_input", title="add test_counter.py", requirements="add test_counter.py",
                    reason="是否批准由派单方将本次交付要求改为仅本地提交？", decision=dict(DECISION))
    daemon.sessions.save(SessionRef(
        session_id="s-mbp", inbox_id="proj:y", executor_id="sde", status="suspended", work_key="cut229-mbp-sde",
        pending_request_id="req-mbp", updated_at="2026-12-03T04:45:21+00:00",
        checkpoint=AutonomousCheckpoint(work_key="cut229-mbp-sde", runner_id="mbp-auto", inner_checkpoint=inner,
                                        pending_request_id="req-mbp").dump(),
        forward=ForwardSpec(target_inbox="proj:y")))
    for message in daemon.outbox.fetch_pending():
        daemon.outbox.mark_sent(message.message_id)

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

    try:
        asyncio.run(run())
        # The fruit approval went to the Steward that dispatched it, with the card the person was shown.
        asked = {e.payload["asker"]: e for e in daemon.inbox.list_events(limit=100) if e.source == QUESTION_SOURCE}
        assert set(asked) == {"s-fruit", "s-asked"} and asked["s-asked"].status == "done"
        question = asked["s-fruit"]
        assert (question.inbox_id, question.payload["asker"], question.payload["request"]) == (
            "proj:x", "s-fruit", "req-fruit")
        assert question.payload["question"] == CARD
        assert question.payload["brief"] == "只交付字体改动"
        # That Steward could not settle it: it comes back to the person as an escalated card with its advice.
        fruit = daemon.sessions.get("s-fruit")
        assert fruit.status == "suspended" and fruit.pending_request_id != "req-fruit"
        assert escalation(fruit.checkpoint)["recommendation"] == "批准"
        [report] = [m for m in daemon.outbox.fetch_pending(limit=100) if m.content.startswith("巡视报告 ")]
        decide = report.content.split("要你定：", 1)[1].split("其他建议：", 1)
        # The node task has nobody between it and the person: the report asks for it, with the developer's advice.
        assert "add test_counter.py（审批 req-mbp" in decide[0]
        assert "没有派活方" in decide[0] and f"推荐：{DECISION['recommendation']}" in decide[0]
        assert "旧的一单（审批 req-old" in decide[0]
        assert "req-fresh" not in report.content
        # The cardless one gets a card where the task answers, and the report points the person to it.
        [card] = [m for m in daemon.outbox.fetch_pending(limit=100) if m.metadata.get("approval_request_id") == "req-asked"]
        assert (card.inbox_id, card.metadata["kind"], card.metadata["session_id"], card.metadata["reply_target"]) == (
            "proj:x:asked", "approval_request", "s-asked", "oc_9")
        assert "答过仍卡着的一单（审批 req-asked" in decide[0] and "proj:x 已经处理过" in decide[0]
        assert "正在应用答复的一单（审批 req-moved" in decide[1] and "咨询还在 proj:x:moved 处理中" in decide[1]
        assert "按原 #303 分支收敛字体交付（审批 req-fruit" in decide[1] and "已交给 proj:x" in decide[1]
    finally:
        daemon.close()
