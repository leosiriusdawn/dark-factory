"""The dashboard's single-flight, short-TTL cache, one slot per key, its policy fixed at construction.

A warm entry is served with no lock. A cold or expired one is refreshed by
one caller while the rest wait on that key's lock and re-check freshness.
Every wait is bounded by :attr:`CachePolicy.lock_acquire_timeout_seconds`.

The dashboard's caches are app-scoped, not module singletons.
:class:`CacheRegistry` builds every one of them together, each from its
production policy (the ``*_POLICY`` constants here) unless a test overrides
it. The app lifespan installs one with :func:`install_caches`, and every
reader reaches its cache through :func:`caches` at call time. Each policy's
rationale stays in its reader module.
"""

from __future__ import annotations

import asyncio
import functools
import logging
import time
import weakref
from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass, field
from enum import StrEnum
from types import MappingProxyType
from typing import Any, Generic, TypeVar

# PEP 696 TypeVar defaults, via typing_extensions: pyright rejects
# `typing.TypeVar(default=...)` under this package's `pythonVersion = "3.11"`.
from typing_extensions import TypeVar as TypeVarD

from dashboard.data.served_read import PassThroughCache, ServedRead
from dashboard.data.shutdown_reap import cancel_and_await

logger = logging.getLogger(__name__)

V = TypeVar('V')
# The KEY type, defaulted to `str` and declared TRAILING so `TTLCache[V]`
# checks without naming one: a defaulted TypeVar may not precede V.
K = TypeVarD('K', default=str)

DEFAULT_LOCK_ACQUIRE_TIMEOUT_SECONDS = 15.0
"""The bound on each wait a caller makes on a key's refresh; it must exceed every healthy refresh, and dashboard/tests/test_tasks_budget.py pins the callers that stay under it."""

DEFAULT_REWARN_EVERY = 100
"""Within one key's bypass streak, every this-many-th bypass logs at WARNING; the rest log at DEBUG."""


@dataclass(frozen=True)
class CachePolicy:
    """How one :class:`TTLCache` behaves, fixed when the cache is built.

    Every numeric field must be > 0. A callable *ttl_seconds* is resolved at
    each freshness and eviction check and is not validated.
    """

    ttl_seconds: float | Callable[[], float]
    lock_acquire_timeout_seconds: float = DEFAULT_LOCK_ACQUIRE_TIMEOUT_SECONDS
    max_live_bypasses_per_key: int = 3
    rewarn_every: int = DEFAULT_REWARN_EVERY
    eviction_ttl_multiple: int = 4
    clock: Callable[[], float] = time.monotonic
    """The monotonic time source freshness, ages and eviction are measured on; bypass ages are on the running loop's clock instead."""

    def __post_init__(self) -> None:
        checked: dict[str, float] = {
            'lock_acquire_timeout_seconds': self.lock_acquire_timeout_seconds,
            'max_live_bypasses_per_key': self.max_live_bypasses_per_key,
            'rewarn_every': self.rewarn_every,
            'eviction_ttl_multiple': self.eviction_ttl_multiple,
        }
        if not callable(self.ttl_seconds):
            checked = {'ttl_seconds': self.ttl_seconds, **checked}
        for name, value in checked.items():
            if not value > 0:  # a NaN fails this comparison too
                raise ValueError(f'CachePolicy.{name} must be > 0, got {value!r}')

    def resolve_ttl(self) -> float:
        """The TTL now: the float, or what the callable returns."""
        ttl = self.ttl_seconds
        return ttl() if callable(ttl) else ttl


class SlotPhase(StrEnum):
    """What the next caller of a key will experience, as :meth:`TTLCache.key_state` reads it."""

    COLD = 'cold'
    FRESH = 'fresh'
    STALE = 'stale'
    REFRESHING = 'refreshing'
    BYPASSING = 'bypassing'
    AT_CAP = 'at_cap'


@dataclass(frozen=True)
class KeyState:
    """One key's observable state."""

    phase: SlotPhase
    age_seconds: float | None
    waiters: int
    live_bypasses: int
    bypass_streak: int


_COLD = KeyState(
    phase=SlotPhase.COLD, age_seconds=None, waiters=0, live_bypasses=0, bypass_streak=0,
)


@dataclass(eq=False)
class _Slot(Generic[V]):
    """Everything the cache holds for one key."""

    entry: tuple[float, V] | None = None  # (policy clock reading when stored, value)
    lock: asyncio.Lock = field(default_factory=asyncio.Lock)
    waiters: int = 0  # callers parked on the lock or on a bypass task
    tracked: tuple[float, asyncio.Task[V]] | None = None  # (loop time started, task)
    live: list[asyncio.Task[V]] = field(default_factory=list)
    streak: int = 0
    retired: bool = False


def _always(_value: object) -> bool:
    return True


class _BypassReason(StrEnum):
    LOCK_TIMEOUT = 'lock_timeout'  # the wait for the key's lock outlived the bound
    INHERITED_BYPASS = 'inherited_bypass'  # the bypass a caller would join outlived it
    AT_CAP = 'bypass_cap'  # the key already has its maximum of live bypasses


# Per reason, the (opening, repeat) messages. The AT_CAP pair also names the cap.
_BYPASS_MESSAGES: dict[_BypassReason, tuple[str, str]] = {
    _BypassReason.LOCK_TIMEOUT: (
        'lock acquisition for key %r timed out after %.2fs '
        '(refresh=%s); a prior refresh for this key has been running '
        'longer than the bound, so single-flight is being skipped '
        'and this refresh is running WITHOUT the lock '
        '(%d consecutive)',
        'lock acquisition for key %r timed out after %.2fs '
        '(refresh=%s), running without the lock (%d consecutive)',
    ),
    _BypassReason.INHERITED_BYPASS: (
        'a shared bypass refresh for key %r that this caller '
        'inherited has itself run longer than the bound (%.2fs) '
        'without completing (refresh=%s); superseding it with a '
        'fresh refresh (%d consecutive)',
        'inherited bypass refresh for key %r has itself run longer '
        'than the bound (%.2fs) without completing (refresh=%s); '
        'superseding it (%d consecutive)',
    ),
    _BypassReason.AT_CAP: (
        'key %r already has %d live bypass refreshes (bound %.2fs, '
        'refresh=%s); declining to start another and joining the '
        'newest instead, so a wedged key cannot exhaust the shared '
        'HTTP connection pool for unrelated keys (%d consecutive)',
        'key %r at the live-bypass cap (%d, bound %.2fs, refresh=%s); '
        'joining the newest live refresh (%d consecutive)',
    ),
}


class TTLCache(Generic[V, K]):
    """Single-flight, short-TTL cache keyed by any hashable.

    ``cache_ok`` (per call) decides whether a refresh's result is stored, so
    an offline marker does not pin itself for the TTL. Single flight holds
    only for cacheable results: a waiter behind a non-cacheable one runs its
    own refresh in turn. Values are returned as stored; copying is the
    caller's business.

    Single flight is bounded. A caller that outwaits the lock bound bypasses
    the lock: it joins the key's tracked bypass while that is within the
    bound, and otherwise starts a new one, superseding the dead one. A key
    has at most ``max_live_bypasses_per_key`` bypasses in flight; at the cap
    a caller joins the newest without a deadline, so a wedged key cannot
    exhaust the shared HTTP pool. Every bypass is logged, WARNING when a
    key's streak opens and every ``rewarn_every``-th time, DEBUG otherwise.
    A bypass is never cancelled except by :meth:`cancel_live_bypasses`.

    A slot leaves the cache only through :meth:`_reclaim`, so key space is
    bounded by disuse: a cold miss sweeps every key past
    ``ttl * eviction_ttl_multiple``.
    """

    def __init__(self, policy: CachePolicy) -> None:
        self._policy = policy
        self._slots: dict[K, _Slot[V]] = {}
        _live_caches.add(self)

    @property
    def policy(self) -> CachePolicy:
        """The policy this cache was built with."""
        return self._policy

    def get_fresh(self, key: K) -> V | None:
        """The cached value for *key* iff still within its TTL, else None."""
        slot = self._slots.get(key)
        entry = None if slot is None else self._fresh_entry(slot)
        return None if entry is None else entry[1]

    def key_state(self, key: K) -> KeyState:
        """*key*'s state, read without changing anything."""
        slot = self._slots.get(key)
        if slot is None:
            return _COLD
        live = sum(1 for task in slot.live if not task.done())
        if self._fresh_entry(slot) is not None:
            phase = SlotPhase.FRESH
        elif live >= self._policy.max_live_bypasses_per_key:
            phase = SlotPhase.AT_CAP
        elif live:
            phase = SlotPhase.BYPASSING
        elif slot.lock.locked() or slot.waiters:
            phase = SlotPhase.REFRESHING
        elif slot.entry is not None:
            phase = SlotPhase.STALE
        else:
            phase = SlotPhase.COLD
        return KeyState(
            phase=phase,
            age_seconds=None if slot.entry is None else self._policy.clock() - slot.entry[0],
            waiters=slot.waiters,
            live_bypasses=live,
            bypass_streak=slot.streak,
        )

    async def get_or_refresh(
        self,
        key: K,
        refresh: Callable[[], Awaitable[V]],
        *,
        cache_ok: Callable[[V], bool] = _always,
    ) -> V:
        """A fresh cached value for *key*, refreshing at most once at a time.

        A warm entry is returned with no lock. Otherwise the caller waits for
        the key's lock, re-checks freshness, and refreshes.
        """
        slot = self._slots.get(key)
        if slot is None:
            slot = self._slots[key] = _Slot()
        elif (entry := self._fresh_entry(slot)) is not None:
            return entry[1]
        if not await self._acquire(slot):
            self._note_bypass(key, slot, refresh, _BypassReason.LOCK_TIMEOUT)
            if (entry := self._fresh_entry(slot)) is not None:
                return entry[1]
            return await self._bypass(key, slot, refresh, cache_ok)
        self._note_acquired(key, slot)
        try:
            if (entry := self._fresh_entry(slot)) is not None:
                return entry[1]
            return await self._refresh_into(slot, refresh, cache_ok)
        finally:
            slot.lock.release()

    async def cancel_live_bypasses(self) -> int:
        """Cancel and await every bypass in flight on the running loop; return how many ended.

        The shutdown reap, and the one place a bypass is cancelled. A bypass
        on another, still-open loop is someone else's work in flight: it keeps
        its place in its key's roster and is not touched. One on a closed loop
        can never run again, so it is dropped uncounted. The rosters are
        rebuilt before any cancellation, so the done-callbacks find nothing
        to unpick. The wait for the unwind is bounded by
        ``shutdown_reap.REAP_UNWIND_TIMEOUT_SECONDS``.
        """
        loop = asyncio.get_running_loop()

        def elsewhere(task: asyncio.Task[V]) -> bool:
            task_loop = task.get_loop()
            return task_loop is not loop and not task_loop.is_closed()

        reap: dict[asyncio.Task[Any], str] = {}
        for key, slot in list(self._slots.items()):
            for task in slot.live:
                if not task.done() and task.get_loop() is loop:
                    reap[task] = repr(key)
            slot.live = [task for task in slot.live if not task.done() and elsewhere(task)]
            if slot.tracked is not None and not elsewhere(slot.tracked[1]):
                slot.tracked = None
            self._reclaim(key)
        return await cancel_and_await(reap, 'detached cache refresh(es)')

    def clear(self) -> None:
        """Forget every key; a refresh in flight lands nowhere."""
        for slot in self._slots.values():
            slot.retired = True
        for key in list(self._slots):
            self._reclaim(key)

    def _fresh_entry(self, slot: _Slot[V]) -> tuple[float, V] | None:
        entry = slot.entry
        if slot.retired or entry is None:
            return None
        return entry if self._policy.clock() - entry[0] < self._policy.resolve_ttl() else None

    async def _acquire(self, slot: _Slot[V]) -> bool:
        """Wait for *slot*'s lock within the bound; False when the bound expired.

        The caller counts as a waiter until it resumes, so a sweep in the
        window between a release and the woken waiter running keeps the slot.
        """
        slot.waiters += 1
        try:
            await asyncio.wait_for(
                slot.lock.acquire(), self._policy.lock_acquire_timeout_seconds,
            )
        except TimeoutError:
            return False
        finally:
            slot.waiters -= 1
        return True

    async def _refresh_into(
        self,
        slot: _Slot[V],
        refresh: Callable[[], Awaitable[V]],
        cache_ok: Callable[[V], bool],
    ) -> V:
        """Sweep, run *refresh*, and store into *slot* iff cacheable and still newest.

        The write goes into the slot object the refresh started on, so a
        retired or reclaimed slot swallows it. A value stamped after this
        refresh started is never overwritten by it.
        """
        for key in list(self._slots):
            self._reclaim(key)
        started = self._policy.clock()
        value = await refresh()
        if cache_ok(value) and not slot.retired and (
            slot.entry is None or slot.entry[0] <= started
        ):
            slot.entry = (self._policy.clock(), value)
        return value

    async def _bypass(
        self,
        key: K,
        slot: _Slot[V],
        refresh: Callable[[], Awaitable[V]],
        cache_ok: Callable[[V], bool],
    ) -> V:
        """Join *slot*'s tracked bypass within the bound, or start one in its place.

        A joiner waits only until the tracked bypass's age reaches the bound,
        then supersedes it, unless another caller already has, in which case
        it re-reads. Bypass ages are on the running loop's clock, the clock
        of the deadlines they race.
        """
        loop = asyncio.get_running_loop()
        while True:
            tracked = slot.tracked
            if tracked is None:
                return await self._start_or_join_at_cap(key, slot, refresh, cache_ok)
            started_at, running = tracked
            remaining = started_at + self._policy.lock_acquire_timeout_seconds - loop.time()
            if not running.done() and remaining > 0:
                try:
                    return await self._join(slot, running, remaining)
                except TimeoutError:
                    pass  # it outlived the bound while this caller waited
            self._note_bypass(key, slot, refresh, _BypassReason.INHERITED_BYPASS)
            if slot.tracked is tracked:
                return await self._start_or_join_at_cap(key, slot, refresh, cache_ok)

    async def _start_or_join_at_cap(
        self,
        key: K,
        slot: _Slot[V],
        refresh: Callable[[], Awaitable[V]],
        cache_ok: Callable[[V], bool],
    ) -> V:
        """Start a bypass for *key*, or at the live cap join the newest one without a deadline.

        The single place a bypass is created. The join is unbounded because
        a bounded one would only come back round to the same cap.
        """
        live = [task for task in slot.live if not task.done()]
        if len(live) >= self._policy.max_live_bypasses_per_key:
            self._note_bypass(key, slot, refresh, _BypassReason.AT_CAP)
            return await self._join(slot, live[-1], None)
        loop = asyncio.get_running_loop()
        task = loop.create_task(self._refresh_into(slot, refresh, cache_ok))
        slot.tracked = (loop.time(), task)
        slot.live.append(task)
        task.add_done_callback(functools.partial(self._bypass_done, key, slot))
        return await self._join(slot, task, None)

    async def _join(self, slot: _Slot[V], task: asyncio.Task[V], timeout: float | None) -> V:
        """Await *task* shielded, within *timeout*, counted among *slot*'s waiters.

        The shield keeps one caller's cancellation or deadline from ending a
        refresh other callers ride on.
        """
        slot.waiters += 1
        try:
            return await asyncio.wait_for(asyncio.shield(task), timeout)
        finally:
            slot.waiters -= 1

    def _bypass_done(self, key: K, slot: _Slot[V], task: asyncio.Task[V]) -> None:
        """Forget a finished bypass, consume its outcome, and offer its key for reclaim."""
        if slot.tracked is not None and slot.tracked[1] is task:
            slot.tracked = None
        slot.live = [other for other in slot.live if other is not task]
        if not task.cancelled():
            task.exception()  # nobody may be left to retrieve it
        self._reclaim(key)

    def _note_bypass(
        self,
        key: K,
        slot: _Slot[V],
        refresh: Callable[[], Awaitable[V]],
        reason: _BypassReason,
    ) -> None:
        """Count one bypass in *key*'s streak and log it under the streak's policy."""
        slot.streak += 1
        streak = slot.streak
        loud = streak == 1 or streak % self._policy.rewarn_every == 0
        opening, repeat = _BYPASS_MESSAGES[reason]
        name = getattr(refresh, '__qualname__', repr(refresh))
        bound = self._policy.lock_acquire_timeout_seconds
        args: tuple[object, ...] = (
            (key, self._policy.max_live_bypasses_per_key, bound, name, streak)
            if reason is _BypassReason.AT_CAP
            else (key, bound, name, streak)
        )
        if loud:
            logger.warning(opening, *args)
        else:
            logger.debug(repeat, *args)

    def _note_acquired(self, key: K, slot: _Slot[V]) -> None:
        """Close *key*'s open bypass streak, if any, with one recovery WARNING."""
        if slot.streak:
            logger.warning(
                'lock for key %r recovered after %d consecutive bypass(es)', key, slot.streak,
            )
            slot.streak = 0

    def _reclaim(self, key: K) -> None:
        """The one removal decision for *key*'s slot.

        A value past ``ttl * eviction_ttl_multiple`` is dropped even from a
        slot still in use, so a callable TTL that grows later cannot revive
        it. The slot itself goes when it is retired, or holds no value and
        nobody holds, waits on or bypasses its lock.
        """
        slot = self._slots.get(key)
        if slot is None:
            return
        entry = slot.entry
        horizon = self._policy.resolve_ttl() * self._policy.eviction_ttl_multiple
        if entry is not None and self._policy.clock() - entry[0] >= horizon:
            slot.entry = None
        if slot.retired or self._unused(slot):
            del self._slots[key]

    def _unused(self, slot: _Slot[V]) -> bool:
        return (
            slot.entry is None
            and not slot.lock.locked()
            and not slot.waiters
            and all(task.done() for task in slot.live)
        )


_live_caches: weakref.WeakSet[TTLCache[Any, Any]] = weakref.WeakSet()
"""Every live cache, enrolled at construction, so the reap reaches each one without a list."""


async def reap_detached_refreshes() -> int:
    """Cancel every live cache's bypasses on the running loop; return how many ended.

    Called from the dashboard app's lifespan teardown. One cache failing to
    reap is logged and does not stop the others; a ``CancelledError`` is the
    shutdown itself being cancelled and propagates.
    """
    total = 0
    for cache in list(_live_caches):
        try:
            total += await cache.cancel_live_bypasses()
        except Exception:
            logger.exception('failed to reap detached refreshes for one cache')
    if total:
        logger.warning('reaped %d detached cache refresh(es) still in flight at shutdown', total)
    return total


# ── the production policies ─────────────────────────────────────────────
# Each reader module keeps its TTL's rationale and points here.

SCHEDULER_POLICY = CachePolicy(ttl_seconds=5.0)
"""The scheduler snapshot cache's (``scheduler.py::get_scheduler_snapshot``)."""

SCHEDULER_STATE_POLICY = CachePolicy(ttl_seconds=5.0)
"""The scheduler-state served read's (``scheduler.py::acquire_scheduler_state``)."""

TASK_SNAPSHOT_POLICY = CachePolicy(ttl_seconds=15.0)
"""The task snapshot unit cache's; its lock bound enters ``burndown.py``'s worst case and ``test_tasks_budget.py``'s reachability pin."""

TASK_LOOKUP_POLICY = CachePolicy(ttl_seconds=600.0)
"""The per-id task lookup cache's; ``test_tasks_budget.py`` pins its lock bound above ``task_lookup.py::LOOKUP_BUDGET_SECONDS``."""

ESCALATION_CORPUS_POLICY = CachePolicy(ttl_seconds=60.0)
"""The escalation corpus walk cache's (``escalation_corpus.py::acquire_corpus``)."""

ANALYTICS_POLICY = CachePolicy(ttl_seconds=60.0)
"""The escalation analytics memo's, one corpus TTL long (``api/escalations.py``)."""

MEMORY_EVALS_POLICY = CachePolicy(ttl_seconds=60.0)
"""The memory-evals response cache's (``api/memory_evals.py``)."""

PRD_DOCUMENTS_POLICY = CachePolicy(ttl_seconds=30.0)
"""The PRD documents served read's (``prd_signal.py::read_prd_documents``)."""

TASK_ACTIVITY_POLICY = CachePolicy(ttl_seconds=60.0)
"""The task activity served read's (``task_activity.py::acquire_activity``)."""

LINEAGE_POLICY = CachePolicy(ttl_seconds=300.0, lock_acquire_timeout_seconds=100.0)
"""The lineage served read's; its lock bound is 2 x ``task_lineage.py::LINEAGE_READ_TIMEOUT``, so a slow read is joined, not re-run."""

LINEAGE_FAILED_READS_POLICY = CachePolicy(ttl_seconds=30.0, lock_acquire_timeout_seconds=100.0)
"""The lineage failed-read cache's: a failure is held for the retry interval, joined within 2 x ``LINEAGE_READ_TIMEOUT``."""


# ── the registry ────────────────────────────────────────────────────────

_NO_OVERRIDES: Mapping[str, CachePolicy] = MappingProxyType({})


@dataclass(frozen=True, eq=False)
class CacheRegistry:
    """Every dashboard cache, built together by :meth:`build` for one app.

    A field is a ``TTLCache`` or a ``ServedRead``; each reader binds its own
    typed local to the one it reads. ``served_corpus`` serves through a
    pass-through, because the corpus is cached in ``escalation_corpus``
    below it, so it has no policy of its own.
    """

    scheduler: TTLCache[Any, Any]
    scheduler_state: ServedRead[Any, Any]
    task_snapshot: TTLCache[Any, Any]
    task_lookup: TTLCache[Any, Any]
    escalation_corpus: TTLCache[Any, Any]
    served_corpus: ServedRead[Any, Any]
    analytics: TTLCache[Any, Any]
    memory_evals: TTLCache[Any, Any]
    prd_documents: ServedRead[Any, Any]
    task_activity: ServedRead[Any, Any]
    lineage: ServedRead[Any, Any]
    lineage_failed_reads: TTLCache[Any, Any]
    served_read_caches: tuple[TTLCache[Any, Any], ...] = field(kw_only=True, repr=False)
    """The TTLCache each policy-bearing ServedRead field serves through, as :meth:`build` made them."""

    def __post_init__(self) -> None:
        held = self.all()
        if len({id(cache) for cache in held}) != len(held):
            raise ValueError(
                'a CacheRegistry holds each cache once: one cache in two places would '
                'share its keys between two readers'
            )

    @classmethod
    def build(cls, overrides: Mapping[str, CachePolicy] = _NO_OVERRIDES) -> CacheRegistry:
        """A registry of new caches, each on its production policy unless *overrides* names it.

        An override for a name that takes no policy is refused, so a typo
        cannot leave a test's cache silently on production.
        """
        production: dict[str, CachePolicy] = {
            'scheduler': SCHEDULER_POLICY,
            'scheduler_state': SCHEDULER_STATE_POLICY,
            'task_snapshot': TASK_SNAPSHOT_POLICY,
            'task_lookup': TASK_LOOKUP_POLICY,
            'escalation_corpus': ESCALATION_CORPUS_POLICY,
            'analytics': ANALYTICS_POLICY,
            'memory_evals': MEMORY_EVALS_POLICY,
            'prd_documents': PRD_DOCUMENTS_POLICY,
            'task_activity': TASK_ACTIVITY_POLICY,
            'lineage': LINEAGE_POLICY,
            'lineage_failed_reads': LINEAGE_FAILED_READS_POLICY,
        }
        unknown = sorted(set(overrides) - set(production))
        if unknown:
            raise ValueError(
                f'CacheRegistry.build: no cache that takes a policy is named '
                f'{", ".join(map(repr, unknown))}; the names that do are '
                f'{", ".join(sorted(production))}'
            )
        policies = {**production, **overrides}

        def cache(name: str) -> TTLCache[Any, Any]:
            return TTLCache(policies[name])

        scheduler_state, prd_documents, task_activity, lineage = served = (
            cache('scheduler_state'), cache('prd_documents'), cache('task_activity'),
            cache('lineage'),
        )
        return cls(
            scheduler=cache('scheduler'),
            scheduler_state=ServedRead(scheduler_state),
            task_snapshot=cache('task_snapshot'),
            task_lookup=cache('task_lookup'),
            escalation_corpus=cache('escalation_corpus'),
            served_corpus=ServedRead(PassThroughCache()),
            analytics=cache('analytics'),
            memory_evals=cache('memory_evals'),
            prd_documents=ServedRead(prd_documents),
            task_activity=ServedRead(task_activity),
            lineage=ServedRead(lineage),
            lineage_failed_reads=cache('lineage_failed_reads'),
            served_read_caches=served,
        )

    def all(self) -> tuple[TTLCache[Any, Any], ...]:
        """Every TTLCache this registry holds, each once, the ServedReads' own among them."""
        return (
            self.scheduler,
            self.task_snapshot,
            self.task_lookup,
            self.escalation_corpus,
            self.analytics,
            self.memory_evals,
            self.lineage_failed_reads,
            *self.served_read_caches,
        )


_installed: CacheRegistry | None = None


def install_caches(registry: CacheRegistry) -> None:
    """Make *registry* the one :func:`caches` answers, replacing any installed before it."""
    global _installed
    _installed = registry


def caches() -> CacheRegistry:
    """The installed registry; ``LookupError`` before any :func:`install_caches`."""
    if _installed is None:
        raise LookupError(
            'no CacheRegistry is installed: the app lifespan (or a test) must call '
            'install_caches(CacheRegistry.build()) before a reader runs'
        )
    return _installed
