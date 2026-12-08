from __future__ import annotations

import asyncio
from dataclasses import dataclass, field

from agent_runtime.adapters.executor_cli.orca_bot import BotMail, BotMailError, OrcaBotExecutor, OrcaBotSpec


@dataclass
class Sent:
    handle: str
    bot: str
    subject: str
    body: str
    thread_id: str
    message_id: str


@dataclass
class FakeMailbox:
    # Orca's mail as the bot executor sees it: terminals, the sends from them and what a bot writes back.
    sent: list[Sent] = field(default_factory=list[Sent])
    opened: list[str] = field(default_factory=list[str])
    closed: list[str] = field(default_factory=list[str])
    inboxes: dict[str, list[BotMail]] = field(default_factory=dict[str, list[BotMail]])
    fail_send: bool = False
    polled: asyncio.Event = field(default_factory=asyncio.Event)
    polls: int = 0

    async def open(self, title: str) -> str:
        handle = f"term_{len(self.opened) + 1}"
        self.opened.append(handle)
        self.inboxes[handle] = []
        return handle

    async def send(self, *, handle: str, bot: str, subject: str, body: str, thread_id: str) -> str:
        if self.fail_send:
            raise BotMailError("orca orchestration send: unknown bot")
        message_id = f"msg_{len(self.sent) + 1}"
        self.sent.append(Sent(handle, bot, subject, body, thread_id, message_id))
        return message_id

    async def find_sent(self, thread_id: str) -> tuple[str, str] | None:
        found = next((s for s in self.sent if s.thread_id == thread_id), None)
        return (found.message_id, found.handle) if found is not None else None

    async def received(self, handle: str) -> list[BotMail]:
        self.polls += 1
        self.polled.set()
        if handle not in self.inboxes:
            raise BotMailError("terminal_not_found")
        return list(self.inboxes[handle])

    async def close(self, handle: str) -> None:
        self.closed.append(handle)
        self.inboxes.pop(handle, None)

    def reply(self, body: str, handle: str | None = None) -> None:
        target = handle or self.sent[-1].handle
        mails = self.inboxes[target]
        mails.append(BotMail(message_id=f"reply_{len(mails) + 1}", body=body, sender="orca_session_id:bot-chat"))


class Clock:
    def __init__(self) -> None:
        self.now = 1_000.0

    def __call__(self) -> float:
        return self.now


def bot_executor(mailbox: FakeMailbox, *, agent: str = "assistant", bot: str = "AI助理", timeout: float = 3600.0,
                 clock: Clock | None = None) -> OrcaBotExecutor:
    spec = OrcaBotSpec(agent_id=agent, bot=bot, timeout_seconds=timeout, poll_seconds=0.01)
    return OrcaBotExecutor(spec, mailbox, clock=clock or Clock())
