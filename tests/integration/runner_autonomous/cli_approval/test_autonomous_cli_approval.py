import json
import sys

import pytest

from tests.support.mixed_node import HUB, NODE, Trial, port, until


@pytest.mark.parametrize("approve", [True, False])
def test_cli_launch_decision_controls_the_process(tmp_path, approve):
    trial = Trial(tmp_path)
    relay, trial.http = port(), port()
    while trial.http == relay:
        trial.http = port()
    marker = tmp_path / "launched"
    script = tmp_path / "cli.py"
    script.write_text(f"from pathlib import Path\nPath({str(marker)!r}).write_text(str(Path.cwd()))\nprint('launched')\n")
    hb = trial.hb.replace("18780", str(relay)).replace('allow_tools = ["cli.launch"]', '').replace(
        'command = "git"\nargs = ["grep", "-n", "-e", "^def ", "--", "*.py"]',
        f'command = {json.dumps(sys.executable)}\nargs = [{json.dumps(str(script))}]').replace(
        'workspace = "snapshot"', 'workspace = "none"')
    trial.write(hb + f"\n[channels]\nport = {trial.http}\n", trial.node.replace("18780", str(relay)))
    with trial.running(HUB), trial.running(NODE):
        until(trial.connected)
        trial.post("demo:main", "command", {"executor_id": "query", "text": "record run directory"}, "cli-marker")
        [(request,)] = until(lambda: trial.rows("SELECT pending_request_id FROM sessions WHERE status='suspended'"))
        assert not marker.exists()
        trial.post("demo:main", "decision", {"event_type": "approval.decided", "approval_request_id": request,
                                            "approved": approve}, "cli-marker")
        until(lambda: trial.rows("SELECT status FROM event_inbox WHERE external_id='decision'") == [("done",)])
        if approve:
            assert marker.exists() and marker.read_text() != str(trial.repo)
            assert "launched" in trial.messages("demo:main")
        else:
            assert not marker.exists() and "rejected by the approver" in trial.messages("demo:main")
        assert trial.rows("SELECT work_key FROM autonomous_worktrees", db="node-state/autonomous_workspaces.db") == []
