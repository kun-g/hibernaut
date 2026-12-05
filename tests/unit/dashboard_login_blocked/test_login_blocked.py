import json
from uuid import uuid4

from dashboard.claude_status import login_blocked


def test_only_the_current_bound_assistant_auth_failure_blocks_the_run(tmp_path, monkeypatch):
    native = str(uuid4())
    workdir = "/work/fruit/hb-task-228"
    started = "2026-12-03T12:44:03+00:00"
    binding = dict(agent="claude", executor_id="sde", handle="term", workdir=workdir, native_session_id=native)
    monkeypatch.setenv("CLAUDE_CONFIG_DIR", str(tmp_path))
    transcript = tmp_path / "projects" / "-work-fruit-hb-task-228" / f"{native}.jsonl"
    transcript.parent.mkdir(parents=True)

    def write(kind, **fields):
        record = dict(sessionId=native, cwd=workdir, timestamp="2026-12-03T12:44:11Z", type=kind,
                      message={"content": "Sign-in required: Login expired"})
        with transcript.open("a") as stream:
            stream.write(json.dumps(record | fields) + "\n")

    def blocked():
        return login_blocked(binding, "sde", workdir, started)

    assert not blocked()
    write("assistant", isApiErrorMessage=True, error="authentication_failed", timestamp="2026-12-03T12:44:01Z")
    assert not blocked()
    write("user", isApiErrorMessage=True, error="authentication_failed")
    write("assistant")
    assert not blocked()
    write("assistant", isApiErrorMessage=True, error="authentication_failed")
    write("last-prompt")
    assert blocked()
    assert not login_blocked(binding, "sde-gpt", workdir, started)
    assert not login_blocked(binding | {"handle": None}, "sde", workdir, started)
    write("assistant", isSidechain=True)
    assert blocked()
    write("assistant")
    assert not blocked()
