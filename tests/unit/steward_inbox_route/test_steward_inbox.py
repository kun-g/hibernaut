from agent_runtime.app.config import parse_config


def config(project):
    return parse_config({
        "runtime": {"default_agent": "chief"},
        "executors": {"claude-code": {"launcher": "claude"}},
        "launchers": {"claude": {"command": "claude"}},
        "agents": {"chief": {"role": "steward", "executor": "claude-code"},
                   "front": {"role": "steward", "executor": "claude-code"},
                   "sde": {"role": "sde", "executor": "claude-code", "review": False}},
        "projects": {"x": {"repo": "o/x", "checkout": "/tmp/x", "inbox_id": ["proj:x", "proj:x:.+"], **project}},
    })


def route(project):
    cfg = config(project)
    return cfg.projects["x"].route("proj:x:sde", cfg.runtime.default_agent)


def test_a_bound_steward_answers_for_the_project():
    bindings = [{"pattern": "proj:x", "default_agent": "front", "agents": ["front"]},
                {"pattern": "proj:x:.+", "default_agent": "sde", "agents": ["sde"]}]
    assert route({"default_agent": "sde", "inbox_bindings": bindings}).steward_inbox == "proj:x"


def test_a_developer_in_the_main_inbox_is_no_dispatcher():
    assert route({"default_agent": "sde"}).steward_inbox == ""


def test_without_a_project_default_the_runtime_s_agent_runs_the_main_inbox():
    assert route({}).steward_inbox == "proj:x"
