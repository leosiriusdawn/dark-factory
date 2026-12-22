"""A read served as a ``Datum``: cached, single-flight, waited on for a bounded time, and
falling back to its last good value (the pattern of ``plans/dashboard-prd-lanes-prd.md`` §4.2).

No clock read: every instant is the caller's injected *now*. The TTL is the
injected cache's own, typically a
``dashboard/src/dashboard/data/ttl_cache.py::TTLCache`` built from its policy.
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Awaitable, Callable, Hashable
from datetime import datetime
from typing import Any, Generic, Protocol, TypeVar

from shared.asyncio_tasks import track_task

from dashboard.data.datum import Datum, DatumState, aged_at, unknown_datum

logger = logging.getLogger(__name__)

K = TypeVar('K', bound=Hashable)
V = TypeVar('V')
T = TypeVar('T')
_KeyIn = TypeVar('_KeyIn', bound=Hashable, contravariant=True)

_OUTLIVED_WAITS: dict[asyncio.Task[Any], str] = {}
"""Each work item still in flight past its caller's wait, held here until it ends, by what it reads."""
_unanswered_wait_count = 0


async def wait_shielded(
    work: Awaitable[T], wait_seconds: float | None, *, what: str,
) -> T:
    """*work*'s outcome, waited on at most *wait_seconds*; past that ``TimeoutError``.

    Work its caller stops waiting on runs on, held until it ends, so it still
    lands for the next caller. Nobody is left to receive a failure it then
    ends in, so that failure is logged as a BUG naming *what*.
    """
    global _unanswered_wait_count
    task = asyncio.ensure_future(work)
    deadline = asyncio.timeout(wait_seconds)
    try:
        async with deadline:
            return await asyncio.shield(task)
    finally:
        if deadline.expired() or not task.done():
            _unanswered_wait_count += 1
        if not task.done():
            _hold_outlived(task, what)


def _hold_outlived(task: asyncio.Task[Any], what: str) -> None:
    """Hold *task* until it ends, named by *what*; work that several waits outlived is held once."""
    if task in _OUTLIVED_WAITS:
        return
    _OUTLIVED_WAITS[task] = what
    track_task(task, on_done=_release_outlived)


def _release_outlived(task: asyncio.Task[Any]) -> None:
    _log_late_failure(_OUTLIVED_WAITS.pop(task), task)


def unanswered_wait_count() -> int:
    """How many waits in this process did not answer their caller with their work's outcome.

    A wait goes unanswered when its deadline expired, or its caller stopped
    waiting, before its work ended. The count only grows.
    """
    return _unanswered_wait_count


async def join_outlived_waits() -> tuple[str, ...]:
    """What each work item it joined reads: every one on the running loop still in flight past
    its caller's wait, awaited to its end.

    They are logged before the join, so a join that never ends names the work it is waiting on.
    """
    loop = asyncio.get_running_loop()
    in_flight = {
        task: what for task, what in list(_OUTLIVED_WAITS.items()) if task.get_loop() is loop
    }
    if not in_flight:
        return ()
    joined = tuple(sorted(in_flight.values()))
    logger.warning("joining work still in flight past its callers' waits: %s", '; '.join(joined))
    await asyncio.wait(in_flight)
    return joined


def _log_late_failure(what: str, task: asyncio.Task[Any]) -> None:
    if task.cancelled() or (failure := task.exception()) is None:
        return
    logger.warning(
        '%s failed after its caller stopped waiting on it; this is a BUG, not an outage',
        what, exc_info=failure,
    )


class ReadCache(Protocol[V, _KeyIn]):
    """The cache a :class:`ServedRead` serves through.

    ``dashboard/src/dashboard/data/ttl_cache.py::TTLCache`` has this shape, and
    so does :class:`PassThroughCache`.
    """

    def get_fresh(self, key: _KeyIn) -> V | None: ...

    async def get_or_refresh(
        self, key: _KeyIn, refresh: Callable[[], Awaitable[V]], *, cache_ok: Callable[[V], bool],
    ) -> V: ...

    def clear(self) -> None: ...


class PassThroughCache(Generic[V, K]):
    """A cache that holds nothing: every refresh runs, and nothing is ever fresh.

    For a served read whose values are cached below it, so the served layer
    keeps only its last good value.
    """

    def get_fresh(self, key: K) -> V | None:
        return None

    async def get_or_refresh(
        self, key: K, refresh: Callable[[], Awaitable[V]], *, cache_ok: Callable[[V], bool],
    ) -> V:
        return await refresh()

    def clear(self) -> None:
        return None


def _itself(key: Hashable) -> Hashable:
    return key


class ServedRead(Generic[K, V]):
    """Serves each key's read through one cache and one last good value.

    A read returns a ``Datum`` and never raises; one that raises anyway is a
    bug, logged and served as a failed read. A read that answers with a value
    (fresh, lower bound or stale) is cached for the cache's TTL and becomes
    the key's last good value. A read that answers unknown is not cached, and
    the key is served its last good value as ``stale`` with the read's
    reason, or the read's unknown before any success.

    With a *wait_seconds*, a request waits that long and is then served the
    last good value as ``stale`` (unknown before any success). The read is
    shielded, so it still lands for the next request.

    A last good value is kept per *last_good_slot* of the key, the key itself
    by default. Keys sharing a slot share one value, the latest success among
    them, so a slot that many short-lived keys pass through holds one value
    rather than one per key.
    """

    def __init__(self, cache: ReadCache[Datum[V], K]) -> None:
        self._cache = cache
        self._last_good: dict[Hashable, Datum[V]] = {}
        self._generation = 0

    async def serve(
        self,
        key: K,
        read: Callable[[], Awaitable[Datum[V]]],
        *,
        now: datetime,
        freshness_bound_seconds: int,
        wait_seconds: float | None = None,
        last_good_slot: Callable[[K], Hashable] = _itself,
    ) -> Datum[V]:
        """*key*'s read as it reads at *now*; a failure is unknown or stale within *freshness_bound_seconds*."""
        cached = self._cache.get_fresh(key)
        if cached is not None:
            return aged_at(cached, now)
        slot = last_good_slot(key)
        try:
            outcome = await wait_shielded(
                self._refresh(key, slot, read, self._generation, freshness_bound_seconds),
                wait_seconds,
                what=f'served read for {key!r}',
            )
        except TimeoutError:
            return self._fallback(
                slot, f'read still in flight after {wait_seconds}s', freshness_bound_seconds,
            )
        if outcome.value is None:
            return self._fallback(
                slot, outcome.reason or 'read answered no value', freshness_bound_seconds,
            )
        return aged_at(outcome, now)

    def clear(self) -> None:
        """Forget every key's cached and last good value; a read in flight lands nowhere."""
        self._cache.clear()
        self._last_good.clear()
        self._generation += 1

    async def _refresh(
        self,
        key: K,
        slot: Hashable,
        read: Callable[[], Awaitable[Datum[V]]],
        generation: int,
        freshness_bound_seconds: int,
    ) -> Datum[V]:
        def current(datum: Datum[V]) -> bool:
            return datum.value is not None and generation == self._generation

        outcome = await self._cache.get_or_refresh(
            key, lambda: self._guarded(key, read, freshness_bound_seconds), cache_ok=current,
        )
        if current(outcome):
            self._last_good[slot] = outcome
        return outcome

    async def _guarded(
        self, key: K, read: Callable[[], Awaitable[Datum[V]]], freshness_bound_seconds: int,
    ) -> Datum[V]:
        try:
            return await read()
        except Exception as exc:
            logger.warning(
                'served read for %r raised instead of answering a Datum; this is a BUG, '
                'not an outage', key, exc_info=True,
            )
            return unknown_datum(
                f'read raised {type(exc).__name__}: {exc}', freshness_bound_seconds,
            )

    def _fallback(self, slot: Hashable, reason: str, freshness_bound_seconds: int) -> Datum[V]:
        good = self._last_good.get(slot)
        if good is None:
            return unknown_datum(reason, freshness_bound_seconds)
        return Datum(
            value=good.value,
            as_of=good.as_of,
            state=DatumState.STALE,
            reason=reason,
            freshness_bound_seconds=freshness_bound_seconds,
        )
