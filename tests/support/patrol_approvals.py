from agent_runtime.adapters.executor_cli.sde import _State
from tests.support.coder_reviewer import fake_command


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
