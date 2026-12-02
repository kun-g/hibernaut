from __future__ import annotations



from runner.protocol import (
    ExecutorCapability,
    RunRequest,
)


def test_runner_protocol_autonomous_flag_roundtrip_and_default() -> None:
    cap_default = ExecutorCapability.from_dict(
        {
            "executor_id": "claude",
            "driver": "claude",
            "supports_resume": True,
            "supports_stream_json": True,
        }
    )
    assert cap_default.autonomous is False

    cap_auto = ExecutorCapability(
        executor_id="sde",
        driver="custom",
        supports_resume=True,
        supports_stream_json=False,
        interactive_surface="orca",
        tool_authorization=True,
        autonomous=True,
    )
    assert ExecutorCapability.from_dict(cap_auto.to_dict()) == cap_auto

    req = RunRequest(
        run_id="run_auto_1",
        namespace="hb",
        project_key="demo",
        owner_scope="demo:main",
        work_key="demo:main:t1",
        executor_id="sde",
        readonly=False,
        prompt="hello",
        authorize_tools=True,
        autonomous=True,
    )
    assert RunRequest.from_dict(req.to_dict()).autonomous is True
