from __future__ import annotations



from agent_runtime.adapters.autonomous_protocol import (
    AutonomousCheckpoint,
    deserialize_outcome,
    pack_envelope,
    serialize_outcome,
    unpack_envelope,
)
from agent_runtime.core.models import (
    DeliveryOutcome,
    Emit,
    Event,
    RunTelemetry,
    SessionRef,
    Silent,
    Suspend,
)


def test_autonomous_protocol_roundtrip() -> None:
    cp = AutonomousCheckpoint(
        work_key="demo:main:t1",
        runner_id="mm5",
        inner_checkpoint='{"phase":"merge"}',
        inner_executor_session_id="claude:abc",
        pending_request_id="req_1",
        waiting_node=False,
    )
    assert AutonomousCheckpoint.load(cp.dump()) == cp
    assert AutonomousCheckpoint.load("not-json") is None

    ev = Event(inbox_id="demo:main", source="feishu", external_id="m1", payload={"text": "fix bug"})
    sess = SessionRef(session_id="s1", inbox_id="demo:main", work_key="demo:main:t1", checkpoint="old")
    env = pack_envelope(
        events=[ev],
        session=sess,
        work_key="demo:main:t1",
        inner_checkpoint='{"phase":"merge"}',
        inner_executor_session_id="claude:abc",
    )
    out_events, out_sess, out_wk = unpack_envelope(env)
    assert len(out_events) == 1 and out_events[0].payload["text"] == "fix bug"
    assert out_wk == "demo:main:t1"
    assert out_sess is not None
    assert out_sess.checkpoint == '{"phase":"merge"}'
    assert out_sess.executor_session_id == "claude:abc"

    emit = Emit(
        messages=("PR merged",),
        session_id="s1",
        executor_session_id="claude:abc",
        status="done",
        close_session=True,
        delivery=DeliveryOutcome(state="merged", pr_url="https://github.com/o/r/pull/9", auto_merge=True),
        telemetry=RunTelemetry(stdout="ok", exit_code=0, runner_id="mm5"),
        chat_reply="done",
    )
    restored_emit = deserialize_outcome(serialize_outcome(emit), runner_id="mm5")
    assert isinstance(restored_emit, Emit)
    assert restored_emit.delivery == emit.delivery
    assert restored_emit.close_session is True
    assert restored_emit.telemetry is not None and restored_emit.telemetry.runner_id == "mm5"

    susp = Suspend(
        request_id="req_9",
        prompt="approve merge?",
        session_checkpoint='{"step":"merge"}',
        resume_after_seconds=None,
        question_brief="brief",
        digest=True,
    )
    restored_susp = deserialize_outcome(serialize_outcome(susp), runner_id="mbp")
    assert isinstance(restored_susp, Suspend)
    assert restored_susp.request_id == "req_9"
    assert restored_susp.digest is True
    assert restored_susp.question_brief == "brief"

    sil = Silent(executor_session_id="claude:abc")
    assert isinstance(deserialize_outcome(serialize_outcome(sil), runner_id="mbp"), Silent)
