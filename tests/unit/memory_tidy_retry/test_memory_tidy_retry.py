import json

import pytest

from agent_runtime.adapters.memory_fs.hub import GovernedMemoryHub
from agent_runtime.adapters.memory_fs.tidy import MemoryTidy
from agent_runtime.adapters.permissions import ProxyResponse
from memory_hub import MemoryHubConfig


def test_failed_or_stale_distillation_retries_from_the_originals(tmp_path):
    hub = GovernedMemoryHub(MemoryHubConfig(memory_root=str(tmp_path)))
    hub.lay_out("lab")
    note = hub.project_dir("lab") / "notes/source.md"
    note.write_text("First observation")
    calls = []

    class Proxy:
        def call_service(self, **kwargs):
            calls.append(kwargs["payload"]["messages"][0]["content"])
            kind = "text"
            if len(calls) == 1:
                kind = "tool_use"
            if len(calls) == 2:
                note.write_text("Revised observation")
            return ProxyResponse(200, json.dumps({"stop_reason": "end_turn", "content": [
                {"type": kind, "text": "Summary"},
            ]}))

    tidy = MemoryTidy(Proxy(), "fixture", "fixture")
    try:
        with pytest.raises(ValueError, match="text block"):
            tidy.run(hub, "lab")
        tidy.run(hub, "lab")
        assert not hub.list_proposals() and not (tmp_path / ".tidy/lab.json").exists()
        tidy.run(hub, "lab")
        tidy.run(hub, "lab")
        assert len(hub.list_proposals()) == 1 and len(calls) == 3
        assert "Revised observation" in calls[-1] and note.read_text() == "Revised observation"
    finally:
        hub.close()
