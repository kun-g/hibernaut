import asyncio
from pathlib import Path

from agent_runtime.core.models import Suspend
from tests.support.empty_guidance import empty_project_guidance
from tests.support.node_reclaim import KEY, ReclaimWorld
from tests.support.sde_on_node import INBOX, AllowExcept, caps, task


def test_pending_snapshot_cannot_remove_reactivated_workspace(tmp_path: Path, monkeypatch) -> None:
    async def scenario() -> None:
        w = ReclaimWorld(tmp_path)
        await w.start()
        try:
            workdir = await w.stop_mid_turn()
            w.reclaimer.request(KEY, owner_scope=INBOX, cause="session closed")
            store = w.world.node_workspaces
            snapshot = store.pending()
            await w.world.disconnect()
            sde = w.world.sde(w.world.remote(node_wait_seconds=0.2))
            reopened = await sde.execute([task(key=KEY)], None, caps(AllowExcept()))
            assert isinstance(reopened, Suspend) and reopened.resume_after_seconds
            assert w.node_workspaces()[0]["status"] == "active"
            await w.world.connect()
            monkeypatch.setattr(store, "pending", lambda: snapshot)
            [outcome] = await w.reclaimer.drain_once()
            assert not outcome.reclaimed
            assert (workdir / "notes.txt").read_text() == "left behind\n"
            assert w.node_workspaces()[0]["status"] == "active"
        finally:
            await w.close()

    with empty_project_guidance():
        asyncio.run(scenario())
