from __future__ import annotations

from collections import deque

from runner.protocol import BUNDLES_KEPT, RunResult


class RecentBundles:
    # Bundles can be tens of MiB each: a result cache keeps the bundle of only the latest few results it holds, for a
    # replayed run_id. An older replay comes back without one, which the caller reports as commits that never arrived.
    def __init__(self, keep: int = BUNDLES_KEPT) -> None:
        self._keep = keep
        self._ids: deque[str] = deque()

    def admit(self, run_id: str, result: RunResult) -> list[str]:
        # The run_ids whose cached results drop their bundle now.
        if not result.bundle or run_id in self._ids:
            return []
        self._ids.append(run_id)
        dropped: list[str] = []
        while len(self._ids) > self._keep:
            dropped.append(self._ids.popleft())
        return dropped
