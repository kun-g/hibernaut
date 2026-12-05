from __future__ import annotations

import asyncio
import time
from collections.abc import Callable, Sequence
from datetime import datetime, timedelta, UTC
from urllib.error import HTTPError

from agent_runtime.core.models import OutboxMessage, to_utc_iso
from agent_runtime.core.ports import ChannelPort, OutboxPort

# Same steps as Switchboard's downlink delivery, so a restart of either side is ridden out the same way.
DEFAULT_RETRY_BACKOFF_SECONDS: tuple[float, ...] = (5.0, 15.0, 45.0, 135.0, 405.0)
# Further steps for a send that never reached the hub (DNS, TLS, refused, timed out): with them a message rides out
# a network outage of up to a day instead of ten minutes (2026-11-28: nine messages lost to a 40-minute outage).
NETWORK_RETRY_TAIL_SECONDS: tuple[float, ...] = (900.0, 1800.0, *(3600.0,) * 23)


def _utc_now() -> datetime:
    return datetime.now(UTC)


class OutboxDispatcher:
    def __init__(
        self,
        *,
        outbox: OutboxPort,
        channel: ChannelPort,
        min_interval_seconds: float = 0.0,
        max_attempts: int | None = None,
        clock: Callable[[], float] = time.monotonic,
        retry_backoff_seconds: Sequence[float] = DEFAULT_RETRY_BACKOFF_SECONDS,
        network_retry_tail_seconds: Sequence[float] = NETWORK_RETRY_TAIL_SECONDS,
        utc_clock: Callable[[], datetime] = _utc_now,
    ) -> None:
        backoff = tuple(float(s) for s in retry_backoff_seconds)
        network = (*backoff, *(float(s) for s in network_retry_tail_seconds)) if backoff else ()
        if any(s < 0 for s in network or backoff):
            raise ValueError("retry_backoff_seconds must not be negative")
        # One first attempt plus one retry per backoff step, unless the caller caps it explicitly; retries beyond the
        # table then reuse its last step.
        attempts_cap = len(network) + 1 if max_attempts is None else max_attempts
        if attempts_cap < 1:
            raise ValueError("max_attempts must be at least 1")
        self._answered_cap = len(backoff) + 1 if max_attempts is None else max_attempts
        self._outbox = outbox
        self._channel = channel
        self._min_interval_seconds = min_interval_seconds
        self._max_attempts = attempts_cap
        self._retry_backoff_seconds = backoff
        self._network_backoff_seconds = network
        self._clock = clock
        self._utc_clock = utc_clock
        self.approval_current: Callable[[str, str], bool] | None = None
        self._last_sent_at: dict[str, float] = {}

    async def dispatch_once(self, limit: int = 20) -> int:
        pending = self._outbox.fetch_pending(limit=limit, now_iso=to_utc_iso(self._utc_clock()))
        sent_count = 0

        for msg in pending:
            if msg.attempts >= self._max_attempts:
                # Rows a build without a final state left pending would otherwise fill every batch.
                self._outbox.mark_failed(msg.message_id, "retry attempts exhausted")
                continue

            now = self._clock()
            last_sent = self._last_sent_at.get(msg.inbox_id)
            if (
                last_sent is not None
                and self._min_interval_seconds > 0.0
                and (now - last_sent) < self._min_interval_seconds
            ):
                # Pacing / anti-spam throttle: defer until min_interval_seconds elapses.
                continue

            try:
                request = msg.metadata.get("approval_request_id") or msg.metadata.get("request_id")
                if (msg.metadata.get("kind") == "approval_request" and isinstance(request, str)
                        and self.approval_current is not None
                        and not await asyncio.to_thread(self.approval_current, msg.inbox_id, request)):
                    continue
                await self._channel.send(msg.inbox_id, msg.content, msg.metadata)
            except Exception as exc:  # noqa: BLE001
                self._record_failure(msg, str(exc), network=_unreached(exc))
            else:
                self._outbox.mark_sent(msg.message_id)
                self._last_sent_at[msg.inbox_id] = self._clock()
                sent_count += 1

        return sent_count

    def _record_failure(self, msg: OutboxMessage, error: str, *, network: bool) -> None:
        steps = self._network_backoff_seconds if network else self._retry_backoff_seconds
        if msg.attempts + 1 >= (self._max_attempts if network else self._answered_cap) or not steps:
            self._outbox.mark_failed(msg.message_id, error)
            return
        step = min(msg.attempts, len(steps) - 1)
        due = self._utc_clock() + timedelta(seconds=steps[step])
        self._outbox.schedule_retry(msg.message_id, error, to_utc_iso(due))

    async def run_forever(
        self,
        interval_seconds: float = 1.0,
        stop_event: asyncio.Event | None = None,
    ) -> None:
        stopper = stop_event or asyncio.Event()
        while not stopper.is_set():
            await self.dispatch_once()
            try:
                await asyncio.wait_for(stopper.wait(), timeout=interval_seconds)
            except TimeoutError:
                continue


def _unreached(exc: BaseException) -> bool:
    # The send never got an answer from the hub: an OSError (URLError, socket and SSL errors, timeouts) raised or
    # chained underneath the channel's own error. A refusal the hub answered with is not one.
    seen: BaseException | None = exc
    for _ in range(8):
        if seen is None:
            return False
        if isinstance(seen, HTTPError):
            # urllib raises an answered HTTP status as an OSError too.
            return False
        if isinstance(seen, OSError):
            return True
        seen = seen.__cause__ or seen.__context__
    return False
