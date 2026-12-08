from __future__ import annotations

import asyncio
import contextlib
import json
import logging
import re
import tempfile
import time
from collections.abc import Callable, Generator, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Protocol, cast

from agent_runtime.adapters.executor_cli.process import is_approval
from agent_runtime.adapters.executor_cli.run_state import read_state, write_state
from agent_runtime.core.models import Emit, EmitStatus, Event, RunOutcome, SessionRef, Suspend, new_id
from agent_runtime.core.ports import RunCapabilities, RunContext

_log = logging.getLogger(__name__)

# The PermissionPort tool every dispatch to a bot passes before anything is sent.
DISPATCH_TOOL = "orca_bot.dispatch"
STATE_FORMAT = 1
_CHECKPOINT_KEY = "orca_bot"
_RESULT_RE = re.compile(r"^\s*HB-RESULT\s+(done|failed)\b[^\n]*\n?", re.IGNORECASE)
_ORCA_TIMEOUT_SECONDS = 90
_SUBJECT_CHARS = 80
_CARD_CHARS = 1500
_KEPT_PROGRESS = 5


class BotMailError(RuntimeError):
    pass


@dataclass(frozen=True, slots=True)
class BotMail:
    message_id: str
    body: str
    sender: str = ""
    subject: str = ""


class BotMailbox(Protocol):
    # Orca's mail as one process outside every agent sees it: it may send only from a live terminal, and an answer
    # comes back only to that terminal's mailbox. Every method raises BotMailError when Orca refuses or is unreachable.
    async def open(self, title: str) -> str: ...

    async def send(self, *, handle: str, bot: str, subject: str, body: str, thread_id: str) -> str: ...

    # The message this host sent earlier under thread_id, as (message_id, sending terminal), or None.
    async def find_sent(self, thread_id: str) -> tuple[str, str] | None: ...

    async def received(self, handle: str) -> list[BotMail]: ...

    async def close(self, handle: str) -> None: ...


@dataclass(frozen=True, slots=True)
class OrcaBotSpec:
    agent_id: str
    # The bot's name in Orca, as `orca bot list` prints it.
    bot: str
    timeout_seconds: float = 8 * 3600.0
    poll_seconds: float = 30.0


class OrcaCLIMailbox:
    # BotMailbox through the orca CLI. environment names a paired Orca server (`orca environment list`) when the bot
    # lives on another machine; worktree is the Orca workspace selector, on the bot's machine, where the mailbox
    # terminal opens.
    def __init__(self, *, worktree: str, environment: str = "", command: str = "orca") -> None:
        self._worktree = worktree
        self._environment = environment
        self._command = command

    async def _call(self, *args: str) -> dict[str, Any]:
        where = ("--environment", self._environment) if self._environment else ()
        try:
            proc = await asyncio.create_subprocess_exec(
                self._command, *args, *where, "--json",
                stdin=asyncio.subprocess.DEVNULL, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE,
            )
        except OSError as exc:
            raise BotMailError(f"orca {args[0]} {args[1]}: {exc}") from exc
        try:
            stdout, stderr = await asyncio.wait_for(proc.communicate(), timeout=_ORCA_TIMEOUT_SECONDS)
        except TimeoutError as exc:
            raise BotMailError(f"orca {args[0]} {args[1]}: no answer in {_ORCA_TIMEOUT_SECONDS}s") from exc
        finally:
            if proc.returncode is None:
                proc.kill()
                await proc.wait()
        try:
            reply: object = json.loads(stdout)
        except json.JSONDecodeError:
            reply = None
        if proc.returncode or not isinstance(reply, dict) or not cast(dict[str, Any], reply).get("ok"):
            detail = (stderr or stdout).decode(errors="replace").strip()[:500]
            raise BotMailError(f"orca {args[0]} {args[1]}: {detail or f'exit {proc.returncode}'}")
        result = cast(dict[str, Any], reply).get("result")
        if not isinstance(result, dict):
            raise BotMailError(f"orca {args[0]} {args[1]}: no result")
        return cast(dict[str, Any], result)

    async def open(self, title: str) -> str:
        # A shell that reads nothing: Orca keeps a mailbox for every live terminal and never types mail into one no
        # agent runs in.
        found = await self._call("terminal", "create", "--worktree", self._worktree, "--title", title,
                                 "--command", "cat > /dev/null")
        terminal: object = found.get("terminal")
        handle = cast(dict[str, Any], terminal).get("handle") if isinstance(terminal, dict) else None
        if not isinstance(handle, str) or not handle:
            raise BotMailError("orca terminal create: no handle")
        return handle

    async def send(self, *, handle: str, bot: str, subject: str, body: str, thread_id: str) -> str:
        with tempfile.TemporaryDirectory(prefix="hb-bot-") as tmp:
            path = Path(tmp, "body.md")
            path.write_text(body, encoding="utf-8")
            sent = await self._call("orchestration", "send", "--to", f"bot:{bot}", "--type", "handoff",
                                    "--chat", "new", "--from", handle, "--thread-id", thread_id,
                                    "--subject", subject, "--body-file", str(path))
        message_id = sent.get("messageId")
        if not isinstance(message_id, str) or not message_id:
            raise BotMailError("orca orchestration send: no message id")
        return message_id

    async def find_sent(self, thread_id: str) -> tuple[str, str] | None:
        listed = await self._call("orchestration", "inbox", "--limit", "500", "--full")
        for row in _rows(listed):
            if row.get("thread_id") == thread_id and row.get("type") == "handoff":
                message_id, sender = row.get("id"), row.get("from_handle")
                if isinstance(message_id, str) and isinstance(sender, str):
                    return message_id, sender
        return None

    async def received(self, handle: str) -> list[BotMail]:
        listed = await self._call("orchestration", "inbox", "--terminal", handle, "--limit", "200", "--full")
        mails = [BotMail(message_id=str(row.get("id", "")), body=str(row.get("body") or ""),
                         sender=str(row.get("from_handle") or ""), subject=str(row.get("subject") or ""))
                 for row in _rows(listed) if row.get("to_handle") == handle]
        # Oldest first: Orca lists the newest first.
        return [m for m in reversed(mails) if m.message_id]

    async def close(self, handle: str) -> None:
        await self._call("terminal", "close", "--terminal", handle)


def _rows(listed: dict[str, Any]) -> list[dict[str, Any]]:
    rows: object = listed.get("messages")
    if not isinstance(rows, list):
        return []
    return [cast(dict[str, Any], r) for r in cast(list[object], rows) if isinstance(r, dict)]


class _LocalRun:
    # The run directory of a Run no registry keeps: it cannot outlive this process.
    def __init__(self, run_dir: str) -> None:
        self.run_dir = run_dir

    @contextlib.contextmanager
    def detachable(self) -> Generator[None]:
        yield

    def should_detach(self) -> bool:
        return False

    def detached(self) -> bool:
        return False


def _waiting(session: SessionRef | None) -> dict[str, Any] | None:
    if session is None or not session.pending_request_id:
        return None
    try:
        raw: object = json.loads(session.checkpoint or "")
    except json.JSONDecodeError:
        return None
    found = cast(dict[str, Any], raw).get(_CHECKPOINT_KEY) if isinstance(raw, dict) else None
    return cast(dict[str, Any], found) if isinstance(found, dict) else None


def _task_text(events: Sequence[Event]) -> tuple[str, str]:
    # (title, text) of the work in this batch: what the forwarding agent wrote, in order.
    title = next((t for e in events if isinstance(t := e.payload.get("title"), str) and t.strip()), "")
    parts = [t.strip() for e in events if isinstance(t := e.payload.get("text"), str) and t.strip()]
    return title.strip(), "\n\n".join(parts)


def result_of(body: str) -> tuple[EmitStatus, str] | None:
    # A bot's result is a message whose first line is HB-RESULT done|failed; anything else is progress.
    found = _RESULT_RE.match(body)
    if found is None:
        return None
    status: EmitStatus = "done" if found.group(1).lower() == "done" else "failed"
    return status, body[found.end():].strip()


class OrcaBotExecutor:
    # An agent whose work is done by a bot in Orca: its Run mails the task to a new chat of the bot from a mailbox
    # terminal of its own, then waits for the one message that carries the result. The send and everything received
    # are kept in the run directory, so a Run resumed after a restart waits on without sending the task again. What
    # the bot does in Orca is outside every gate of Hibernaut: the gate here decides only whether it gets the task.
    def __init__(
        self,
        spec: OrcaBotSpec,
        mailbox: BotMailbox,
        *,
        clock: Callable[[], float] = time.time,
    ) -> None:
        self._spec = spec
        self._mailbox = mailbox
        self._clock = clock

    @property
    def executor_id(self) -> str:
        return self._spec.agent_id

    async def execute(self, events: Sequence[Event], session: SessionRef | None, caps: RunCapabilities) -> RunOutcome:
        with tempfile.TemporaryDirectory(prefix="hb-bot-run-") as tmp:
            return await self._drive(events, session, caps, _LocalRun(tmp))

    async def execute_resumable(
        self, events: Sequence[Event], session: SessionRef | None, caps: RunCapabilities, run: RunContext
    ) -> RunOutcome:
        return await self._drive(events, session, caps, run)

    async def resume(
        self, events: Sequence[Event], session: SessionRef | None, caps: RunCapabilities, run: RunContext
    ) -> RunOutcome:
        return await self._drive(events, session, caps, run)

    async def _drive(
        self, events: Sequence[Event], session: SessionRef | None, caps: RunCapabilities, run: RunContext
    ) -> RunOutcome:
        session_id = session.session_id if session is not None else new_id("sess")
        state, _why = read_state(run.run_dir, STATE_FORMAT)
        if state is None:
            work = [e for e in events if not is_approval(e)]
            waiting = _waiting(session)
            approved: dict[str, Any] | None = None
            if waiting is not None:
                assert session is not None
                task = cast(dict[str, Any], waiting.get("task"))
                key = str(waiting.get("key"))
                if work:
                    # What came meanwhile goes to the bot with the task the person is deciding on.
                    _, text = _task_text(work)
                    task = {**task, "text": "\n\n".join(filter(None, (str(task.get("text", "")), text)))}
                answers = [e for e in events if e.payload.get("approval_request_id") == session.pending_request_id]
                if not answers:
                    return Suspend(request_id=session.pending_request_id or new_id("req"), prompt="",
                                   session_id=session_id, session_checkpoint=_checkpoint(task, key))
                if answers[-1].payload.get("approved") is not True:
                    return self._emit(session_id, "the dispatch was declined", "stopped")
                approved = task
            else:
                title, text = _task_text(work)
                if not text:
                    return self._emit(session_id, "nothing to send: the events carry no text", "refused")
                inbox_id = events[0].inbox_id
                task = {"agent_id": self._spec.agent_id, "bot": self._spec.bot, "inbox_id": inbox_id,
                        "title": title, "text": text}
                key = f"hibernaut:{self._spec.agent_id}:{work[0].event_id}"
            # Judged at every dispatch: an approval answers one wait for this same task and never lifts a block.
            decision = caps.permissions.check(DISPATCH_TOOL, task)
            if decision.action == "block":
                return self._emit(session_id, decision.reason, "refused")
            if decision.action == "defer" and approved != task:
                return Suspend(request_id=decision.request_id or new_id("req"), prompt=self._card(task, decision.reason),
                               session_checkpoint=_checkpoint(task, key), session_id=session_id)
            state = {"format": STATE_FORMAT, "phase": "sending", "key": key, "task": task, "handle": ""}
            write_state(run.run_dir, state)
        if state.get("phase") == "sending":
            sent = await self._send(state, run, session_id)
            if isinstance(sent, Emit):
                return sent
            state = sent
        return await self._wait(state, run, session_id)

    async def _send(self, state: dict[str, Any], run: RunContext, session_id: str) -> dict[str, Any] | Emit:
        # Sends the task once: a message found under the Run's key was sent before a crash or a retry, and is waited on.
        key, task = str(state["key"]), cast(dict[str, Any], state["task"])
        handle = str(state.get("handle") or "")
        try:
            found = await self._mailbox.find_sent(key)
            if found is None:
                if not handle:
                    handle = await self._mailbox.open(f"hibernaut ← bot:{self._spec.bot}")
                    write_state(run.run_dir, {**state, "handle": handle})
                message_id = await self._mailbox.send(handle=handle, bot=self._spec.bot,
                                                      subject=self._subject(task), body=self._brief(task, handle),
                                                      thread_id=key)
            else:
                message_id, handle = found
        except BotMailError as exc:
            again = await self._sent_anyway(key)
            if again is None:
                await self._close(handle)
                return self._emit(session_id, f"the task did not reach bot:{self._spec.bot}: {exc}", "failed")
            message_id, handle = again
        waiting: dict[str, Any] = {**state, "phase": "waiting", "handle": handle, "message_id": message_id,
                   "deadline": self._clock() + self._spec.timeout_seconds, "seen": [], "progress": []}
        write_state(run.run_dir, waiting)
        return waiting

    async def _sent_anyway(self, key: str) -> tuple[str, str] | None:
        # A send that errored may still have gone out.
        try:
            return await self._mailbox.find_sent(key)
        except BotMailError:
            return None

    async def _wait(self, state: dict[str, Any], run: RunContext, session_id: str) -> RunOutcome:
        handle = str(state["handle"])
        seen = [str(s) for s in cast(list[object], state.get("seen", []))]
        progress = [str(p) for p in cast(list[object], state.get("progress", []))]
        deadline = float(state["deadline"])
        with run.detachable():
            while True:
                try:
                    mails = await self._mailbox.received(handle)
                except BotMailError as exc:
                    # Orca may be restarting or the network down: the deadline still ends the wait.
                    _log.warning("bot:%s mailbox %s: %s", self._spec.bot, handle, exc)
                    mails = []
                fresh = [m for m in mails if m.message_id not in seen]
                for mail in fresh:
                    seen.append(mail.message_id)
                    found = result_of(mail.body)
                    if found is not None:
                        await self._close(handle)
                        status, text = found
                        return Emit(messages=(f"[bot:{self._spec.bot}] {status}\n{text}".rstrip(),),
                                    session_id=session_id, status=status)
                    progress = [*progress, mail.body.strip()][-_KEPT_PROGRESS:]
                if fresh:
                    write_state(run.run_dir, {**state, "seen": seen, "progress": progress})
                if self._clock() >= deadline:
                    await self._close(handle)
                    hours = self._spec.timeout_seconds / 3600
                    said = "\n\n".join(progress)
                    detail = f"bot:{self._spec.bot} sent no result within {hours:g}h" + (
                        f"; what it sent meanwhile:\n{said}" if said else "; it sent nothing")
                    return self._emit(session_id, detail, "failed")
                await asyncio.sleep(self._spec.poll_seconds)

    async def _close(self, handle: str) -> None:
        if not handle:
            return
        try:
            await self._mailbox.close(handle)
        except BotMailError as exc:
            _log.warning("bot:%s mailbox %s was not closed: %s", self._spec.bot, handle, exc)

    def _subject(self, task: dict[str, Any]) -> str:
        first = str(task.get("title") or "").strip() or str(task.get("text", "")).strip().splitlines()[0]
        return f"[HB] {first}"[:_SUBJECT_CHARS]

    def _brief(self, task: dict[str, Any], handle: str) -> str:
        return (
            f"{str(task.get('text', '')).strip()}\n\n---\n"
            f"这件活由 Hibernaut（Inbox `{task.get('inbox_id')}`）派来，结果要交回给它。\n"
            "- 做完交一次结果：用本消息 payload 里的 reply 命令（每条请求只收一次回答），或 "
            f"`orca orchestration send --to {handle} --subject \"<标题>\" --body-file <文件>`。\n"
            "- 结果正文第一行只写 `HB-RESULT done`（做完了）或 `HB-RESULT failed`（做不了），下面写结果和证据。"
            "Hibernaut 只认第一行是这一行的消息，别的回信都当进展。\n"
            "- 「已接」和中途进展不必回；要回就别带 HB-RESULT。\n"
            f"- {self._spec.timeout_seconds / 3600:g} 小时内没收到结果，Hibernaut 按失败处理，之后的回信它收不到。"
        )

    def _card(self, task: dict[str, Any], reason: str) -> str:
        text = str(task.get("text", ""))
        shown = text if len(text) <= _CARD_CHARS else text[:_CARD_CHARS] + "…"
        title = str(task.get("title") or "")
        return (f"派活给 Orca bot `{self._spec.bot}`（{task.get('inbox_id')}）{f'：{title}' if title else ''}\n\n{shown}\n\n"
                f"批准后原文发给它，结果回到派活的 Inbox；它在 Orca 里做的事 Hibernaut 的审批管不到。({reason})")

    def _emit(self, session_id: str, detail: str, status: EmitStatus) -> Emit:
        return Emit(messages=(f"[bot:{self._spec.bot}] {status}: {detail}",), session_id=session_id, status=status)


def _checkpoint(task: dict[str, Any], key: str) -> str:
    return json.dumps({_CHECKPOINT_KEY: {"task": task, "key": key}}, ensure_ascii=False)
