import json
import sys

from tests.support.mixed_node import HUB, NODE, Trial, port, until


def test_three_peers_run_the_same_configured_command(tmp_path):
    trial = Trial(tmp_path)
    relay, trial.http = port(), port()
    while relay == trial.http:
        trial.http = port()
    script = tmp_path / "peer.py"
    script.write_text("""import os, time
from pathlib import Path
root = Path(__file__).parent
pid = os.getppid()
(root / f"entered-{pid}").touch()
deadline = time.monotonic() + 30
while not (root / "release").exists() and time.monotonic() < deadline:
    time.sleep(.025)
print(f"peer {pid}")
""")
    hb = trial.hb.replace("18780", str(relay)).replace('[runner]\n', '[runner]\nmax_concurrent = 1\n').replace(
        '[runner.autonomous]\n', '[runner.autonomous]\ninclude_host_node = true\n').replace(
        'command = "git"\nargs = ["grep", "-n", "-e", "^def ", "--", "*.py"]',
        f'command = {json.dumps(sys.executable)}\nargs = [{json.dumps(str(script))}]')
    trial.write(hb + f"\n[channels]\nport = {trial.http}\n", trial.node)
    configs = []
    for name in ("mini", "mbp"):
        config = f"{name}.toml"
        configs.append(config)
        (tmp_path / config).write_text(trial.node.replace("local-node", name).replace("18780", str(relay))
                                      .replace("node-state", name).replace("max_concurrent = 2", "max_concurrent = 1"))
    with trial.running(HUB) as host, trial.running(NODE, configs[0]) as mini, trial.running(NODE, configs[1]) as mbp:
        until(lambda: all("relay connected" in (tmp_path / f"{config}.log").read_text() for config in configs))
        inboxes = [f"demo:task-{i}" for i in range(3)]
        for i, inbox in enumerate(inboxes):
            trial.post(inbox, f"job-{i}", {"executor_id": "query", "text": "identify peer"}, "same-key")
        pids = {p.pid for p in (host, mini, mbp)}
        until(lambda: all((tmp_path / f"entered-{pid}").exists() for pid in pids))
        (tmp_path / "release").touch()
        until(lambda: all(trial.messages(inbox).startswith("peer ") for inbox in inboxes))
        assert {trial.messages(inbox) for inbox in inboxes} == {f"peer {pid}" for pid in pids}
        print(f"three loopback peers host={host.pid} mini={mini.pid} mbp={mbp.pid}")
