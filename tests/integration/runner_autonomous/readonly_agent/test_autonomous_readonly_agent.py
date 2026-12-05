# A read-only agent moved onto an autonomous node ([executors.<id>] readonly = true, listed in
# [runner.autonomous] executors): the hub sends it to the node, the node runs it in the read-only shape, every tool
# call outside Read / Grep / Glob in the worktree is refused on the node and the rest asks the hub's PermissionPort.
import json
import subprocess

from tests.support.mixed_node import HUB, NODE, Trial, port, until
from tests.support.runner_remote import _fake_claude
from tests.support.runner_tool_gate import plan


def test_hub_sends_the_readonly_agent_to_the_node_and_only_reads_run(tmp_path):
    trial = Trial(tmp_path)
    git_dir = trial.repo
    subprocess.run(["git", "-C", str(git_dir), "update-ref", "refs/remotes/origin/main", "HEAD"], check=True)
    log = tmp_path / "ask.jsonl"
    command = _fake_claude(tmp_path / "ask-bin", log)
    relay, trial.http = port(), port()
    while trial.http == relay:
        trial.http = port()
    hb = trial.hb.replace("18780", str(relay)).replace(
        'allow_tools = ["cli.launch"]', 'allow_tools = ["cli.launch", "Read", "Grep", "Glob"]').replace(
        'executors = ["query", "review", "dev"]', 'executors = ["query", "review", "dev", "ask"]')
    hb += f'\n[executors.ask]\nreadonly = true\ncommand = {json.dumps(str(command))}\ntimeout_seconds = 60\n'
    trial.write(hb + f"\n[channels]\nport = {trial.http}\n", trial.node.replace("18780", str(relay)))
    with trial.running(HUB), trial.running(NODE):
        until(trial.connected)
        text = plan(("Read", {"file_path": "calc.py"}), ("Bash", {"command": "git push origin HEAD"}),
                    ("Read", {"file_path": "/etc/hosts"}), ("Write", {"file_path": "calc.py", "content": "x"}))
        trial.post("demo:main", "ask-1", {"executor_id": "ask", "text": text}, "ask-1")
        until(lambda: trial.rows("SELECT status FROM event_inbox WHERE external_id='ask-1'") == [("done",)], limit=40)
        assert "all done" in trial.messages("demo:main")
        entries = [json.loads(line) for line in log.read_text().splitlines()]
        assert [(e["tool"], e["args"]) for e in entries if e["kind"] == "ran"] == [("Read", {"file_path": "calc.py"})]
        assert sorted(e["tool"] for e in entries if e["kind"] == "denied") == ["Bash", "Read", "Write"]
        (run,) = trial.rows("SELECT executor_id, runner_id FROM runs WHERE executor_id='ask'", db="ledger.db") or [None]
        assert run == ("ask", "local-node")
    assert subprocess.run(["git", "-C", str(git_dir), "status", "--porcelain"], capture_output=True, text=True,
                          check=True).stdout == ""
