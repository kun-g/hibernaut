import json

import pytest

from tests.support.mixed_node import HUB, NODE, Trial


def test_documented_pair(tmp_path):
    trial = Trial(tmp_path)
    hub, node = trial.check(HUB), trial.check(NODE)
    assert hub.returncode == node.returncode == 0, (hub.stderr, node.stderr)
    names = sorted(e["executor_id"] for e in json.loads(node.stdout)["executors"])
    print(hub.stdout.strip(), names)
    assert names == ["dev", "query", "review"]


@pytest.mark.parametrize(("extra", "overlap", "reason"), [
    ('[executors.ops]\nrole = "steward"\n', "ops", "requires control hub state"),
    ('[runner.sde]\nroles = ["dev"]\n', "", "both runner.sde.roles"),
    ("", "legacy-cli", "both runner.executors"),
])
def test_invalid_assignment(tmp_path, extra, overlap, reason):
    trial = Trial(tmp_path)
    hb = trial.hb + extra
    if overlap == "ops":
        hb = hb.replace('"review", "dev"]', '"review", "dev", "ops"]')
    elif overlap == "legacy-cli":
        hb = hb.replace("executors = []", 'executors = ["query"]')
    trial.write(hb, trial.node)
    for module, exit_code in [(HUB, 1), (NODE, 2)]:
        result = trial.check(module)
        print(module, result.returncode, result.stderr.strip())
        assert result.returncode == exit_code and reason in result.stderr
