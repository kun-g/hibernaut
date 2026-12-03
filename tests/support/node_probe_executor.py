import json
import os
from pathlib import Path
from uuid import uuid4

from agent_runtime.core.models import Emit, Suspend


class MarkerExecutor:
    def __init__(self, name, project):
        self.executor_id = name
        self.directory = Path(project.checkout).resolve().parent

    async def execute(self, events, session, caps):
        checkpoint = session.checkpoint if session else None
        nonce = json.loads(checkpoint)["nonce"] if checkpoint else uuid4().hex
        decision = caps.permissions.check("probe.marker", {"nonce": nonce})
        if decision.action == "defer":
            return Suspend(request_id=decision.request_id, prompt="Write the test marker?",
                           session_checkpoint=json.dumps({"nonce": nonce}))
        if decision.action == "block":
            return Emit(messages=(decision.reason,), status="refused")
        with (self.directory / "approved-marker").open("x") as marker:
            marker.write(f"{os.getpid()} {nonce}")
        return Emit(messages=(f"marker {nonce}",))
