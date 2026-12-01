# Hibernaut with [runner] fallback_command: the named agent runs on the node when one is online, here when none is.
from __future__ import annotations

import json
from pathlib import Path
from typing import Any

from tests.support.runner_pilot import OTHER
from tests.support.runner_tool_gate import plan
from tests.support.runner_remote import AGENT, INBOX, REMOTE_ID, RemoteDeployment, _fake_claude
from tests.support.runner_remote import remote  # noqa: F401 -- pytest fixture, requested by parameter name

HERE = "hb-host"


def _started(log: Path) -> list[dict[str, Any]]:
    if not log.exists():
        return []
    return [e for e in map(json.loads, log.read_text().splitlines()) if e["kind"] == "start"]


def test_the_agent_runs_here_while_no_node_is_online_and_on_the_node_once_it_is(remote: RemoteDeployment) -> None:
    here_log = remote.root / "here-cli.log"
    command = _fake_claude(remote.root / "here-bin", here_log)
    remote.write(node_wait_seconds=0.2, extra=f'runner_id = "{HERE}"\nfallback_command = "{command}"\n')
    remote.start_hb()
    remote.start_runner()

    remote.finished(remote.ask(("Read", {"file_path": "README.md"})))
    (run,) = remote.runs(INBOX)
    assert (run["executor_id"], run["runner_id"], run["emit_status"]) == (AGENT, HERE, "done")
    assert len(_started(here_log)) == 1 and remote.cli("start") == []
    assert "runs on this host: no online runner" in remote.hb_log.read_text()

    remote.start_node()
    remote.finished(remote.post(INBOX, key="second", agent_id=AGENT, text=plan(("Read", {"file_path": "README.md"}))))
    assert remote.runs(INBOX)[-1]["runner_id"] == REMOTE_ID
    assert len(_started(here_log)) == 1 and len(remote.cli("start")) == 1
    remote.assert_original_path(OTHER)


def test_a_run_cut_off_with_its_node_finishes_here_once(remote: RemoteDeployment) -> None:
    here_log = remote.root / "here-cli.log"
    command = _fake_claude(remote.root / "here-bin", here_log)
    remote.write(node_wait_seconds=0.2, extra=f'runner_id = "{HERE}"\nfallback_command = "{command}"\n')
    # The dropped connection enters the transient retry lane; shorten only that lane's backoff.
    remote.launch_hb(("-c", "from functools import partial; from agent_runtime.app import main; "
                            "main.RunLedger = partial(main.RunLedger, retry_delays=(0.05, 0.15, 0.45)); "
                            "raise SystemExit(main.main())"))
    remote.start_node()
    release = remote.root / "release"
    held = remote.ask(("wait_for_file", {"path": str(release)}))
    remote.until(lambda: remote.cli("waiting"))
    assert remote.stop_node() == 0
    release.touch()  # only this host's copy is still there to see it
    remote.until(lambda: remote.status(held) == "done", timeout=60)
    assert len(remote.cli("start")) == 1 and remote.cli("released") == []
    assert len(_started(here_log)) == 1
    assert len(remote.outbox(INBOX)) == 1
    (run,) = remote.runs(INBOX)
    assert (run["runner_id"], run["emit_status"]) == (HERE, "done")
