from __future__ import annotations

import asyncio
import contextlib
import hashlib
import hmac
import json
import os
import stat
import sys
import tempfile
from collections.abc import AsyncGenerator, Callable
from pathlib import Path
from typing import Any

from agent_runtime.adapters.delivery import (
    DeliveryDetached,
    DeliveryInterrupted,
    DeliveryRecord,
    DeliveryRequest,
    DeliveryWaiting,
    PRDelivery,
)
from agent_runtime.adapters.delivery.pr_delivery import DELIVERY_TOOLS, ToolStatus
from agent_runtime.adapters.executor_cli.delivery_mcp import SERVER_NAME
from agent_runtime.adapters.executor_cli.tool_socket import MAX_SOCKET_PATH, clip, line_server, request_of
from agent_runtime.core.ports import PermissionPort

DELIVERY_SCRIPT = Path(__file__).with_name("delivery_mcp.py")
DELIVERY_SERVER = SERVER_NAME
# open_pr again after "moved" or "stale" follows the base; the code order gives up after this many (_MAX_MAIN_MOVES).
_MAX_OPEN_PR = 4
_MAX_CALLS = 20
_NEXT: dict[ToolStatus, str] = {
    "done": "The PR is open at the pushed head. Next: wait_ci, then merge (where this project merges).",
    "held": "A gate stopped this call (see held_by, approval or notes). Do not work around it: end your turn and "
            "report; a person or the dispatcher answers an approval, and Hibernaut gives you a delivery turn again.",
    "waiting": "Nothing to do until GitHub reports: end your turn now and report done. Hibernaut wakes you with a new "
               "delivery turn; then call wait_ci again.",
    "passed": "CI passed on the PR head. Next: merge.",
    "stale": "The PR fell behind its base or conflicts with it, so CI cannot run. Next: open_pr, then wait_ci.",
    "moved": "The base moved after CI passed, or the branch has commits the PR has not (see notes). Next: open_pr, "
             "then wait_ci, then merge.",
    "merged": "Merged. The delivery is complete: end your turn and report done.",
    "problem": "See problem. A handback is yours to fix on this branch as your skill describes; anything else, end "
               "your turn and report.",
}


def socket_path(session_id: str) -> Path:
    # One path per session for its whole life: an interactive session keeps the MCP server it was started with, and
    # the runtime serves there only while it runs a delivery turn of that session.
    base = tempfile.gettempdir()
    if len(os.fsencode(base)) > MAX_SOCKET_PATH - 48:
        base = "/tmp"
    name = hashlib.sha256(session_id.encode("utf-8")).hexdigest()[:16]
    return Path(base) / f"hb-delivery-{os.getuid()}" / f"{name}.sock"


def mcp_server(session_id: str, token: str) -> dict[str, Any]:
    return {"type": "stdio", "command": sys.executable,
            "args": ["-I", str(DELIVERY_SCRIPT), str(socket_path(session_id)), token]}


def _private_dir(path: Path) -> None:
    path.mkdir(mode=0o700, exist_ok=True)
    found = os.lstat(path)
    if not stat.S_ISDIR(found.st_mode) or found.st_uid != os.getuid():
        raise PermissionError(f"{path} is not a directory of this user")
    path.chmod(0o700)


class DeliveryToolbox:
    # The delivery tools of one delivery turn: each call runs PRDelivery.run_tool, whose gates hold whoever calls.
    # Beside them this turn refuses open_pr and merge while the branch has changes the passed review has not seen
    # (unreviewed names them), and records what the turn ended with for the SDE to act on.
    def __init__(
        self,
        delivery: PRDelivery,
        request: DeliveryRequest,
        *,
        token: str,
        permissions: PermissionPort,
        approved: frozenset[str],
        is_interrupted: Callable[[], bool],
        should_detach: Callable[[], bool],
        unreviewed: Callable[[str, str], str],
    ) -> None:
        self._delivery = delivery
        self._request = request
        self._token = token
        self._permissions = permissions
        self._approved = approved
        self._is_interrupted = is_interrupted
        self._should_detach = should_detach
        self._unreviewed = unreviewed
        # "tool: status" per call, for the delivery history.
        self.calls: list[str] = []
        # The wait the last call ended in; the request a PR update wakes is the one that call registered.
        self.waiting: DeliveryWaiting | None = None
        # open_pr or merge refused for unreviewed changes.
        self.refused = ""
        # A stop or detach raised inside a call; the SDE raises it again once the turn is over.
        self.stopped: DeliveryInterrupted | DeliveryDetached | None = None
        self._open_prs = 0
        self._inflight: set[asyncio.Future[tuple[str, bool]]] = set()

    @contextlib.asynccontextmanager
    async def serve(self, session_id: str) -> AsyncGenerator[None]:
        path = socket_path(session_id)
        _private_dir(path.parent)
        try:
            async with line_server(str(path), self._answer):
                try:
                    yield
                finally:
                    path.unlink(missing_ok=True)
        finally:
            # A call keeps running in its thread when its connection goes (the turn was stopped or the session
            # died): the turn is over only once that call is, so nothing else delivers this task beside it.
            await self._drain()

    async def _drain(self) -> None:
        if not self._inflight:
            return
        calls = asyncio.gather(*self._inflight, return_exceptions=True)
        cancelled = False
        while not calls.done():
            try:
                await asyncio.shield(calls)
            except asyncio.CancelledError:
                # A cancel while draining still waits for the calls, then goes on.
                cancelled = True
        if cancelled:
            raise asyncio.CancelledError

    async def _answer(self, line: bytes) -> dict[str, Any]:
        item = request_of(line)
        if item is None:
            return {"text": "malformed request", "error": True}
        token = item.get("token")
        if not isinstance(token, str) or not hmac.compare_digest(token.encode(), self._token.encode()):
            return {"text": "this session may not deliver this task", "error": True}
        call = asyncio.ensure_future(asyncio.to_thread(self.call, item.get("name")))
        self._inflight.add(call)
        call.add_done_callback(self._inflight.discard)
        text, error = await asyncio.shield(call)
        return {"text": clip(text), "error": error}

    def call(self, name: object) -> tuple[str, bool]:
        if not isinstance(name, str) or name not in DELIVERY_TOOLS:
            return f"unknown tool {name}; there are {', '.join(DELIVERY_TOOLS)}", True
        if self.stopped is not None:
            return f"Hibernaut stopped this delivery ({self.stopped}); end your turn.", True
        if len(self.calls) >= _MAX_CALLS:
            return f"{_MAX_CALLS} delivery calls in one turn: end your turn and report.", True
        if name == "open_pr":
            if self._open_prs >= _MAX_OPEN_PR:
                return (f"open_pr was called {_MAX_OPEN_PR} times in this turn and the base kept moving: end your turn "
                        "and report.", True)
            self._open_prs += 1
        if name in ("open_pr", "merge"):
            base = self._delivery.record(self._request.work_key).base_sha
            changed = self._unreviewed(base, "")
            if changed:
                self.refused, self.waiting = changed, None
                self.calls.append(f"{name}: refused, unreviewed changes")
                return (f"{name} refused: the branch has changes since the passed review ({changed}). Commit your "
                        "fix and report done: Hibernaut reviews the change, then gives you a delivery turn again.", True)
        try:
            status, wait = self._delivery.run_tool(
                name, self._request, permissions=self._permissions, approved=self._approved,
                is_interrupted=self._is_interrupted, should_detach=self._should_detach, vet=self._unreviewed,
            )
        except (DeliveryInterrupted, DeliveryDetached) as exc:
            self.stopped = exc
            self.calls.append(f"{name}: stopped")
            return f"Hibernaut stopped this delivery ({exc}); end your turn.", True
        self.calls.append(f"{name}: {status}")
        self.waiting = wait
        rec = self._delivery.record(self._request.work_key)
        return _text(name, status, rec, wait), status == "problem"


def _text(name: str, status: ToolStatus, rec: DeliveryRecord, wait: DeliveryWaiting | None) -> str:
    out: dict[str, Any] = {"tool": name, "result": status, "delivery": rec.state}
    if rec.pr_url:
        out["pr"] = rec.pr_url
    if rec.head_sha:
        out["head"] = rec.head_sha
    if rec.bump:
        out["version"] = rec.version_line()
    if rec.ci:
        out["ci"] = rec.ci
    if wait is not None:
        out["waiting"] = str(wait)
    if rec.merge_hold:
        out["held_by"] = f"{rec.merge_hold}: {rec.merge_hold_detail}"
    if rec.approval:
        out["approval"] = f"{rec.approval} waits for a decision ({rec.approval_ask or 'person'}): {rec.problem}"
    elif rec.problem:
        out["problem"] = rec.problem
    if rec.handback:
        out["handback"] = rec.handback
    if rec.notes:
        out["notes"] = rec.notes
    out["next"] = _NEXT[status]
    return json.dumps(out, ensure_ascii=False, indent=1)
