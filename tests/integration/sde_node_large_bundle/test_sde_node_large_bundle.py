# A bundle larger than the relay's default 1 MiB frame still crosses from the node: after hello the hub reads node
# frames up to MAX_NODE_MESSAGE_BYTES.
from __future__ import annotations

import asyncio
import hashlib
from pathlib import Path

from agent_runtime.core.models import Emit
from tests.support.empty_guidance import empty_project_guidance
from tests.support.sde_on_node import REPORT, AllowExcept, NodeWorld, caps, host_workdir, task, temp_root, write_and_commit


def test_a_bundle_over_one_mebibyte_is_taken_in() -> None:
    with temp_root() as tmp, empty_project_guidance():
        world = NodeWorld(Path(tmp))

        async def scenario() -> None:
            await world.start()
            try:
                # Random bytes do not compress: the bundle stays over 2 MiB.
                make = {"tool": "Bash", "args": {"command": "head -c 2400000 /dev/urandom > blob.bin"}}
                world.set_plan({"calls": [make, *write_and_commit("notes.md", "blob\n", "blob")[1:]],
                                "report": REPORT})
                outcome = await world.sde(world.remote()).execute([task()], None, caps(AllowExcept()))
                assert isinstance(outcome, Emit), outcome
                assert "[sde] delivered" in outcome.messages[0], outcome.messages[0]
                node_blob = Path(world.node_calls()[0]["cwd"]) / "blob.bin"
                here = host_workdir(outcome) / "blob.bin"
                assert here.stat().st_size == 2_400_000
                assert hashlib.sha256(here.read_bytes()).digest() == hashlib.sha256(node_blob.read_bytes()).digest()
            finally:
                await world.close()

        asyncio.run(scenario())
