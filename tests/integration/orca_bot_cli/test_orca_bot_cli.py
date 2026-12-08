from __future__ import annotations

import asyncio
import contextlib
import json
import os
import stat
import sys
import tempfile
import unittest
from collections.abc import Generator
from pathlib import Path
from typing import Any
from unittest import mock

from agent_runtime.adapters.executor_cli.orca_bot import OrcaBotExecutor, OrcaBotSpec, OrcaCLIMailbox
from agent_runtime.core.models import Emit, Event
from tests.support import fake_orca_mail
from tests.support.fakes import InMemoryPermission


class _Run:
    def __init__(self, run_dir: str) -> None:
        self.run_dir = run_dir
        self.parked = asyncio.Event()

    @contextlib.contextmanager
    def detachable(self) -> Generator[None]:
        self.parked.set()
        yield

    def should_detach(self) -> bool:
        return False

    def detached(self) -> bool:
        return True


class _Caps:
    permissions = InMemoryPermission()


class OrcaCLIBotTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self) -> None:
        root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.state = root / "orca.json"
        orca = root / "orca"
        orca.write_text(f'#!/bin/sh\nexec "{sys.executable}" "{fake_orca_mail.__file__}" "$@"\n')
        orca.chmod(orca.stat().st_mode | stat.S_IXUSR)
        self.enterContext(mock.patch.dict(os.environ, {"FAKE_ORCA_STATE": str(self.state),
                                                      "FAKE_ORCA_BOTS": "AI助理,SDE III"}))
        self.run_dir = root / "run"
        self.run_dir.mkdir()
        self.mailbox = OrcaCLIMailbox(worktree="path:/Users/me/workspace", environment="mbp", command=str(orca))

    def executor(self, bot: str = "AI助理") -> OrcaBotExecutor:
        return OrcaBotExecutor(OrcaBotSpec(agent_id="assistant", bot=bot, timeout_seconds=600, poll_seconds=0.05),
                               self.mailbox)

    def saved(self) -> dict[str, Any]:
        return json.loads(self.state.read_text())

    async def sent_handle(self) -> str:
        for _ in range(200):
            if self.state.exists() and any(m["type"] == "handoff" for m in self.saved()["messages"]):
                return next(m["from_handle"] for m in self.saved()["messages"] if m["type"] == "handoff")
            await asyncio.sleep(0.02)
        raise AssertionError("nothing was sent")

    @staticmethod
    def task() -> list[Event]:
        return [Event(inbox_id="proj:hb:bot:weekly", source="agent:forward", external_id="f1",
                      payload={"text": "列出本周合并的 PR，不要改任何东西", "title": "周报"}, event_id="evt_1")]

    async def test_the_cli_sends_from_a_mailbox_terminal_and_reads_the_marked_reply_there(self) -> None:
        running = asyncio.create_task(self.executor().execute_resumable(self.task(), None, _Caps(), _Run(str(self.run_dir))))
        handle = await self.sent_handle()
        fake_orca_mail.reply(self.state, handle, "已接")
        fake_orca_mail.reply(self.state, handle, "HB-RESULT done\n本周 3 个 PR")
        outcome = await asyncio.wait_for(running, 30)

        self.assertIsInstance(outcome, Emit)
        assert isinstance(outcome, Emit)
        self.assertEqual((outcome.status, outcome.messages), ("done", ("[bot:AI助理] done\n本周 3 个 PR",)))
        calls = self.saved()["calls"]
        # Every command goes to the bot's own Orca, as JSON.
        self.assertTrue(all(c[-3:] == ["--environment", "mbp", "--json"] for c in calls), calls)
        [send] = [c for c in calls if c[:2] == ["orchestration", "send"]]
        for flag, value in (("--to", "bot:AI助理"), ("--type", "handoff"), ("--chat", "new"), ("--from", handle),
                            ("--thread-id", "hibernaut:assistant:evt_1"), ("--subject", "[HB] 周报")):
            self.assertEqual(send[send.index(flag) + 1], value)
        [create] = [c for c in calls if c[:2] == ["terminal", "create"]]
        self.assertEqual(create[create.index("--worktree") + 1], "path:/Users/me/workspace")
        self.assertFalse(self.saved()["terminals"][handle]["open"])

    async def test_a_resumed_run_finds_its_message_and_waits_on_without_a_second_send(self) -> None:
        run = _Run(str(self.run_dir))
        first = asyncio.create_task(self.executor().execute_resumable(self.task(), None, _Caps(), run))
        handle = await self.sent_handle()
        await asyncio.wait_for(run.parked.wait(), 30)
        first.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await first

        resumed = asyncio.create_task(self.executor().resume(self.task(), None, _Caps(), _Run(str(self.run_dir))))
        fake_orca_mail.reply(self.state, handle, "HB-RESULT failed\n读不到仓库")
        outcome = await asyncio.wait_for(resumed, 30)
        assert isinstance(outcome, Emit)
        self.assertEqual(outcome.status, "failed")
        self.assertEqual(sum(1 for m in self.saved()["messages"] if m["type"] == "handoff"), 1)
        self.assertEqual(len(self.saved()["terminals"]), 1)

    async def test_a_bot_orca_does_not_know_fails_the_run_at_once(self) -> None:
        outcome = await asyncio.wait_for(
            self.executor("Nobody").execute_resumable(self.task(), None, _Caps(), _Run(str(self.run_dir))), 30)
        assert isinstance(outcome, Emit)
        self.assertEqual(outcome.status, "failed")
        self.assertIn("bot_not_found", outcome.messages[0])
        self.assertEqual([t["open"] for t in self.saved()["terminals"].values()], [False])
