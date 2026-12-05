"""The cold pre-provision runs at most once per continuous use of a worktree.

Verifies of one cold worktree run concurrently (tasks 2997 and 12725): each
would otherwise run its own ``uv sync``/``npm ci`` on the same cold venv, and a
late one would wipe ``node_modules`` under a sibling's running JS suite
(esc-5656-5). So overlapping callers wait on the single in-flight provision and
later callers skip it.

A use of a worktree begins when its first ``in_use`` hold opens and ends when
its last one closes. Within a use the provision counts as done once it has run,
or if it was fresher than the TTL when the use began, however long the use
lasts. Between uses the TTL from the provision's completion governs, and
entries expire: a fresh ``_merge-<uuid>`` path is never revisited, so a
permanent entry would leak, and a warm-lane path reset in place to cold must
re-provision rather than skip on a stale marker.

Bound: an entry lives while its worktree is in use or its provision is fresher
than the TTL.
"""

from __future__ import annotations

import asyncio
import contextlib
import time
from collections.abc import Awaitable, Callable, Iterator
from dataclasses import dataclass, field
from pathlib import Path


@dataclass
class _Worktree:
    users: int = 0
    done_at: float | None = None
    held: bool = False
    lock: asyncio.Lock = field(default_factory=asyncio.Lock)


class PreprovisionCoalescer:
    def __init__(
        self, *, ttl: float = 300.0, clock: Callable[[], float] = time.monotonic,
    ) -> None:
        if ttl < 0:
            raise ValueError(f'ttl must be non-negative, got {ttl!r}')
        self._ttl = ttl
        self._clock = clock
        self._worktrees: dict[str, _Worktree] = {}

    def __len__(self) -> int:
        return len(self._worktrees)

    @contextlib.contextmanager
    def in_use(self, worktree: Path) -> Iterator[None]:
        with self._use(worktree):
            yield

    async def provision_once(
        self, worktree: Path, provision: Callable[[], Awaitable[bool]],
    ) -> bool:
        """Run *provision* unless this use already has; True when skipped."""
        with self._use(worktree) as entry:
            if entry.held:
                return True
            async with entry.lock:
                if entry.held:
                    return True
                ok = await provision()
                entry.done_at = self._clock()
                entry.held = True
                return ok

    @contextlib.contextmanager
    def _use(self, worktree: Path) -> Iterator[_Worktree]:
        # No await between the lookup and the count update, so this is atomic
        # under asyncio's cooperative scheduling without a guard lock.
        entry = self._worktrees.setdefault(str(Path(worktree).resolve()), _Worktree())
        if entry.users == 0:
            self._begin_use(entry)
        entry.users += 1
        try:
            yield entry
        finally:
            entry.users -= 1
            if entry.users == 0:
                entry.held = False
                self._evict_idle()

    def _begin_use(self, entry: _Worktree) -> None:
        # A lock per use is never bound to an earlier event loop, and no
        # provision can be in flight on an entry nobody holds.
        entry.held = self._fresh(entry)
        entry.lock = asyncio.Lock()

    def _fresh(self, entry: _Worktree) -> bool:
        return entry.done_at is not None and self._clock() - entry.done_at < self._ttl

    def _evict_idle(self) -> None:
        stale = [
            key for key, entry in self._worktrees.items()
            if entry.users == 0 and not self._fresh(entry)
        ]
        for key in stale:
            del self._worktrees[key]
