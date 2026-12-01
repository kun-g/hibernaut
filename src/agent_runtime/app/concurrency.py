from __future__ import annotations

import asyncio
import logging
from collections import Counter
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from itertools import count as _counter

from agent_runtime.app.projects import AmbiguousProjectMatch
from agent_runtime.core.models import Event, InboxBinding
from agent_runtime.core.ports import InboxPort, OpenRunPort, SessionStorePort
from agent_runtime.engine import AgentWorker

_log = logging.getLogger(__name__)


@dataclass(frozen=True, slots=True)
class ConcurrencyLimits:
    projects: Mapping[str, int] = field(default_factory=dict[str, int])
    executors: Mapping[str, int] = field(default_factory=dict[str, int])
    agents: Mapping[str, int] = field(default_factory=dict[str, int])
    # Agents whose Runs in a project go to relay nodes: they take a slot of this host only when they fall back to it.
    remote_executors: frozenset[str] = frozenset()
    # Those of them with no agent or driver limit: their Runs sent to the nodes may number the nodes' online slots plus
    # this host's, the most that can execute at once when the rest fall back here. Not a policy: Runs of the agent on
    # this host do not count.
    remote_unbounded: frozenset[str] = frozenset()


@dataclass(frozen=True, slots=True)
class LimitKeys:
    project: str | None = None
    # The driver the agent runs on; a legacy executor is its own agent and driver.
    executor: str | None = None
    agent: str | None = None
    # The worker picks an executor bridged to the relay nodes: no slot of this host until the Run falls back to it.
    remote: bool = False


class ConcurrencyLimiter:
    # This host is one Runner among the relay nodes: local_slots ([runner.local] max_concurrent) caps the Runs executed
    # here, nodes cap their own. Project, executor and agent limits are policy and count Runs wherever they execute.
    # Used only on the pool's event loop: check and take happen without an await in between, so they are atomic.
    # Shared across config-reload generations so retired Runs keep counting against the current limits until they finish.
    def __init__(self, local_slots: int, limits: ConcurrencyLimits | None = None) -> None:
        self._local_slots = local_slots
        self._limits = limits or ConcurrencyLimits()
        self._held: dict[str, LimitKeys] = {}
        # Held inboxes admitted for a remote executor; they hold no local slot.
        self._remote: set[str] = set()
        # Those admitted for an agent of limits.remote_unbounded.
        self._remote_unbounded: set[str] = set()
        self._node_capacity: Callable[[], int] = lambda: 0
        # Local slots taken by Runs that fell back from the relay nodes.
        self._fallen_back = 0
        # Every driver and agent counted for an inbox until its dispatch ends: the keys it was admitted with and those
        # of later batches, which have no limit then but may be given one by a reload.
        self._counted: dict[str, tuple[set[str], set[str]]] = {}
        self._projects: Counter[str] = Counter()
        self._executors: Counter[str] = Counter()
        self._agents: Counter[str] = Counter()
        self._listeners: list[Callable[[], None]] = []
        # First come first served between fallen-back Runs (tickets) and inboxes queued in the pool: both draw a
        # sequence number when they start waiting. Kept here, not in the pool, so a reload's handoff keeps the order;
        # an inbox leaves when it is admitted or its pool drains.
        self._seq = _counter()
        self._tickets: dict[int, asyncio.Future[None]] = {}
        self._waiting: dict[str, int] = {}
        # Keys a waiting inbox was last refused with, dropped by its next wake: a recheck on them costs no reads.
        self._refused: dict[str, LimitKeys] = {}

    def subscribe(self, listener: Callable[[], None]) -> Callable[[], None]:
        self._listeners.append(listener)

        def _unsubscribe() -> None:
            try:
                self._listeners.remove(listener)
            except ValueError:
                pass

        return _unsubscribe

    def attach_nodes(self, capacity: Callable[[], int]) -> Callable[[], None]:
        # capacity: the relay nodes' online slots. Returns what to call when they change.
        self._node_capacity = capacity
        return self._notify

    def enqueue(self, inbox_id: str) -> None:
        # A wake: the inbox keeps its place if it already waits, and is checked again on fresh keys.
        self._waiting.setdefault(inbox_id, next(self._seq))
        self._refused.pop(inbox_id, None)

    def dequeue(self, *inbox_ids: str) -> None:
        for inbox_id in inbox_ids:
            self._waiting.pop(inbox_id, None)
            self._refused.pop(inbox_id, None)
        self.settle()

    def refused(self, inbox_id: str) -> LimitKeys | None:
        return self._refused.get(inbox_id)

    def still_refused(self, inbox_id: str) -> bool:
        keys = self._refused.get(inbox_id)
        return keys is not None and not self._available(inbox_id, keys)

    def _notify(self) -> None:
        for listener in tuple(self._listeners):
            listener()

    def next_seq(self) -> int:
        return next(self._seq)

    def reconfigure(self, local_slots: int, limits: ConcurrencyLimits | None = None) -> None:
        if local_slots < 1:
            raise ValueError("[runner.local] max_concurrent must be >= 1")
        self._local_slots = local_slots
        self._limits = limits or ConcurrencyLimits()
        # Refused keys follow the old drivers and limits: until the pool resolves them again, every queued inbox may
        # lack only a local slot, so no ticket overtakes it to a slot this adds.
        self._refused.clear()
        self.settle()
        self._notify()

    @property
    def active(self) -> int:
        return len(self._held)

    @property
    def local_active(self) -> int:
        return len(self._held) - len(self._remote) + self._fallen_back

    def _local_full(self) -> bool:
        return self.local_active >= self._local_slots

    def saturated(self) -> bool:
        # Nothing queued can start: this host is full and no executor runs elsewhere.
        return self._local_full() and not self._limits.remote_executors

    def held(self, inbox_id: str) -> LimitKeys | None:
        return self._held.get(inbox_id)

    def admits(self, inbox_id: str, needed: LimitKeys) -> bool:
        # Whether work of the needed agent may run in the slot held for another event of the inbox: a slot taken for a
        # relay node never runs work on this host, nor the other way round.
        held = self._held.get(inbox_id)
        if held is None:
            # A worker used outside the pool has no slot to compare with.
            return True
        if (inbox_id in self._remote) != needed.remote:
            return False
        return (
            (needed.executor is None or needed.executor == held.executor
             or needed.executor not in self._limits.executors)
            and (needed.agent is None or needed.agent == held.agent or needed.agent not in self._limits.agents)
        )

    def _ticket_ahead(self, inbox_id: str) -> bool:
        # An inbox not queued (a caller outside the pool) comes after every ticket.
        since = self._waiting.get(inbox_id)
        return bool(self._tickets) and (since is None or min(self._tickets) < since)

    def _policy_allows(self, project_key: str | None, executor_key: str | None, agent_key: str | None) -> bool:
        return all(
            key is None or key not in limits or used[key] < limits[key]
            for key, used, limits in (
                (project_key, self._projects, self._limits.projects),
                (executor_key, self._executors, self._limits.executors),
                (agent_key, self._agents, self._limits.agents),
            )
        )

    def _available(self, inbox_id: str, keys: LimitKeys) -> bool:
        if inbox_id in self._held:
            return False
        # A fallen-back Run waiting from earlier than the inbox goes first.
        if not keys.remote and (self._local_full() or self._ticket_ahead(inbox_id)):
            return False
        if (keys.remote and keys.agent in self._limits.remote_unbounded
                and len(self._remote_unbounded) >= self._node_capacity() + self._local_slots):
            return False
        return self._policy_allows(keys.project, keys.executor, keys.agent)

    def _waits_for_local_slot_only(self, inbox_id: str, keys: LimitKeys | None) -> bool:
        # Not considered since its last wake counts too: it may be such an inbox.
        return keys is None or (inbox_id not in self._held and not keys.remote
                                and self._policy_allows(keys.project, keys.executor, keys.agent))

    def available(
        self, inbox_id: str, *, project_key: str | None, executor_key: str | None, agent_key: str | None = None,
        remote: bool = False,
    ) -> bool:
        return self._available(inbox_id, LimitKeys(project_key, executor_key, agent_key, remote))

    def try_acquire(
        self, inbox_id: str, *, project_key: str | None, executor_key: str | None, agent_key: str | None = None,
        remote: bool = False,
    ) -> bool:
        keys = LimitKeys(project_key, executor_key, agent_key, remote)
        if not self._available(inbox_id, keys):
            if inbox_id in self._waiting:
                self._refused[inbox_id] = keys
            return False
        self._waiting.pop(inbox_id, None)
        self._refused.pop(inbox_id, None)
        self._held[inbox_id] = keys
        if remote:
            self._remote.add(inbox_id)
            if agent_key in self._limits.remote_unbounded:
                self._remote_unbounded.add(inbox_id)
        self._counted[inbox_id] = (set(), set())
        if project_key is not None:
            self._projects[project_key] += 1
        self.count(inbox_id, executor_key=executor_key, agent_key=agent_key)
        return True

    def count(self, inbox_id: str, *, executor_key: str | None, agent_key: str | None) -> None:
        counted = self._counted.get(inbox_id)
        if counted is None:
            # A worker used outside the pool has no slot.
            return
        for key, mine, used in (
            (executor_key, counted[0], self._executors),
            (agent_key, counted[1], self._agents),
        ):
            if key is not None and key not in mine:
                mine.add(key)
                used[key] += 1

    def release(self, inbox_id: str) -> None:
        keys = self._held.pop(inbox_id, None)
        if keys is None:
            return
        self._remote.discard(inbox_id)
        self._remote_unbounded.discard(inbox_id)
        if keys.project is not None:
            self._projects[keys.project] -= 1
            if self._projects[keys.project] <= 0:
                del self._projects[keys.project]
        for mine, used in zip(self._counted.pop(inbox_id), (self._executors, self._agents), strict=True):
            for key in mine:
                used[key] -= 1
                if used[key] <= 0:
                    del used[key]
        self.settle()
        self._notify()

    def _queue_head(self) -> int | None:
        # The oldest queued inbox that lacks only a slot of this host.
        return min((seq for inbox_id, seq in self._waiting.items()
                    if self._waits_for_local_slot_only(inbox_id, self._refused.get(inbox_id))), default=None)

    def settle(self) -> None:
        # Hand free local slots to waiting tickets older than any local work the pool holds back for want of one.
        while self._tickets and not self._local_full():
            seq = min(self._tickets)
            head = self._queue_head()
            if head is not None and head < seq:
                return
            future = self._tickets.pop(seq)
            if not future.done():
                self._fallen_back += 1
                future.set_result(None)

    async def host_slot(self, stop: asyncio.Event) -> Callable[[], None] | None:
        # A slot of this host for a Run that fell back from the relay nodes; None when stop is set first.
        if stop.is_set():
            return None
        seq = self.next_seq()
        future: asyncio.Future[None] = asyncio.get_running_loop().create_future()
        self._tickets[seq] = future
        self.settle()
        try:
            if not future.done():
                stopped = asyncio.ensure_future(stop.wait())
                try:
                    await asyncio.wait({future, stopped}, return_when=asyncio.FIRST_COMPLETED)
                finally:
                    stopped.cancel()
        except BaseException:
            self._drop_ticket(seq, future)
            raise
        if stop.is_set() or not future.done():
            self._drop_ticket(seq, future)
            return None
        released = False

        def _release() -> None:
            nonlocal released
            if released:
                return
            released = True
            self._fallen_back -= 1
            self.settle()
            self._notify()

        return _release

    def _drop_ticket(self, seq: int, future: asyncio.Future[None]) -> None:
        # Given up while waiting, or in the same round the slot was granted: then the slot goes back.
        self._tickets.pop(seq, None)
        if future.done() and not future.cancelled():
            self._fallen_back -= 1
            self.settle()
        else:
            future.cancel()
        # Local work queued behind this ticket may start now.
        self._notify()


@dataclass(frozen=True, slots=True)
class LimitRoute:
    project: str | None = None
    default_executor: str | None = None
    binding: InboxBinding | None = None
    # The worker's hold policy for this inbox, e.g. UnmatchedProjectHold; held events never run, so they need no quota.
    hold: Callable[[Event], str | None] | None = None
    # Agents the inbox's executor registry bridges to the relay nodes.
    remote: frozenset[str] = frozenset()


class LimitKeyResolver:
    def __init__(
        self,
        *,
        inbox: InboxPort,
        sessions: SessionStorePort,
        open_runs: OpenRunPort | None,
        route: Callable[[str], LimitRoute],
        global_default_executor: str | None,
        # Agent id -> the [executors.<id>] it runs on; an id not listed is its own executor.
        drivers: Mapping[str, str] | None = None,
    ) -> None:
        self._inbox = inbox
        self._sessions = sessions
        self._open_runs = open_runs
        self._route = route
        self._global_default = global_default_executor
        self._drivers = drivers or {}

    def __call__(self, inbox_id: str) -> LimitKeys:
        try:
            route = self._route(inbox_id)
        except AmbiguousProjectMatch:
            # The worker factory raises it again and the pool reports it there.
            return LimitKeys()
        # Resolved without any limit too: a reload may bring the first one while this Run is in progress.
        try:
            return self._next_keys(inbox_id, route)
        except Exception:  # noqa: BLE001
            _log.warning("Next executor of inbox %s cannot be determined; its executor limit is not applied",
                         inbox_id, exc_info=True)
            return LimitKeys(route.project)

    def event_keys(self, event: Event, route: LimitRoute) -> LimitKeys:
        try:
            return self._agent_keys(route, AgentWorker.expected_executor_id(
                event, self._sessions, binding=route.binding, project_default=route.default_executor,
                global_default=self._global_default,
            ))
        except Exception:  # noqa: BLE001
            _log.warning("Executor of event %s in inbox %s cannot be determined; its executor limit is not applied",
                         event.event_id, event.inbox_id, exc_info=True)
            return LimitKeys(route.project)

    def _agent_keys(self, route: LimitRoute, agent_id: str | None) -> LimitKeys:
        if agent_id is None:
            return LimitKeys(route.project)
        return LimitKeys(route.project, self.driver(agent_id), agent_id, agent_id in route.remote)

    def driver(self, agent_id: str) -> str:
        return self._drivers.get(agent_id, agent_id)

    def _next_keys(self, inbox_id: str, route: LimitRoute) -> LimitKeys:
        # What the worker runs first: a Run a stopped process detached, else the first event it may claim.
        for run in self._open_runs.list_open(inbox_id) if self._open_runs is not None else ():
            return self._agent_keys(route, run.executor_id)
        for event in self._inbox.fetch_pending(inbox_id):
            if route.hold is None or route.hold(event) is None:
                return self.event_keys(event, route)
        return LimitKeys(route.project)


class ExecutorQuotaHold:
    # One per worker. An inbox holds one agent's and driver's slot per dispatch but may have batches for several, some
    # arriving mid-run. From the first event that needs another limited slot on, nothing more is claimed in this
    # dispatch, so inbox order is kept; on_defer makes the pool queue the inbox again under that event's keys.
    # Only that first event is checked again: later ones would overtake it.
    def __init__(
        self,
        inbox_id: str,
        *,
        limiter: ConcurrencyLimiter,
        keys_of: Callable[[Event], LimitKeys],
        on_defer: Callable[[str], None],
        inner: Callable[[Event], str | None] | None = None,
    ) -> None:
        self._inbox_id = inbox_id
        self._limiter = limiter
        self._keys_of = keys_of
        self._on_defer = on_defer
        self._inner = inner
        self._admitted: set[str] = set()
        self._blocking: str | None = None

    def __call__(self, event: Event) -> str | None:
        reason = self._inner(event) if self._inner is not None else None
        if reason is not None:
            return reason
        # Admitted events are checked again: a replay can put one back to pending for another executor.
        if (self._blocking in (None, event.event_id) or event.event_id in self._admitted) and self._covered(event):
            if self._blocking == event.event_id:
                self._blocking = None
            self._admitted.add(event.event_id)
            return None
        if self._blocking is None:
            self._blocking = event.event_id
            self._on_defer(self._inbox_id)
        return "waiting for an executor slot"

    def _covered(self, event: Event) -> bool:
        return self._limiter.admits(self._inbox_id, self._keys_of(event))
