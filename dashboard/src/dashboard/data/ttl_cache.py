"""The dashboard's single-flight, short-TTL cache, one slot per key, its policy fixed at construction.

A warm entry is served with no lock. A cold or expired one is refreshed by
one caller while the rest wait on that key's lock and re-check freshness.
Every wait is bounded by :attr:`CachePolicy.lock_acquire_timeout_seconds`.
"""

from __future__ import annotations

import asyncio
import time
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from enum import StrEnum
from typing import Any, Generic, TypeVar

# PEP 696 TypeVar defaults, via typing_extensions: pyright rejects
# `typing.TypeVar(default=...)` under this package's `pythonVersion = "3.11"`.
from typing_extensions import TypeVar as TypeVarD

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

    Every field must be > 0. A callable *ttl_seconds* is resolved at each
    freshness and eviction check and is not validated.
    """

    ttl_seconds: float | Callable[[], float]
    lock_acquire_timeout_seconds: float = DEFAULT_LOCK_ACQUIRE_TIMEOUT_SECONDS
    max_live_bypasses_per_key: int = 3
    rewarn_every: int = DEFAULT_REWARN_EVERY
    eviction_ttl_multiple: float = 4

    def __post_init__(self) -> None:
        checked: dict[str, Any] = {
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

    entry: tuple[float, V] | None = None  # (time.monotonic() when stored, value)
    lock: asyncio.Lock = field(default_factory=asyncio.Lock)
    waiters: int = 0  # callers parked on the lock or on a bypass task
    tracked: tuple[float, asyncio.Task[V]] | None = None  # (loop time started, task)
    live: list[asyncio.Task[V]] = field(default_factory=list)
    streak: int = 0
    retired: bool = False


def _always(_value: object) -> bool:
    return True


class TTLCache(Generic[V, K]):
    """Single-flight, short-TTL cache keyed by any hashable.

    ``cache_ok`` (per call) decides whether a refresh's result is stored, so
    an offline marker does not pin itself for the TTL. Single flight holds
    only for cacheable results: a waiter behind a non-cacheable one runs its
    own refresh in turn. Values are returned as stored; copying is the
    caller's business.

    A slot leaves the cache only through :meth:`_reclaim`, so key space is
    bounded by disuse: a cold miss sweeps every key past
    ``ttl * eviction_ttl_multiple``.
    """

    def __init__(self, policy: CachePolicy) -> None:
        if not isinstance(policy, CachePolicy):
            raise TypeError(f'TTLCache takes a CachePolicy, got {type(policy).__name__}')
        self._policy = policy
        self._slots: dict[K, _Slot[V]] = {}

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
            age_seconds=None if slot.entry is None else time.monotonic() - slot.entry[0],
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
            if (entry := self._fresh_entry(slot)) is not None:
                return entry[1]
            return await self._refresh_into(slot, refresh, cache_ok)
        try:
            if (entry := self._fresh_entry(slot)) is not None:
                return entry[1]
            return await self._refresh_into(slot, refresh, cache_ok)
        finally:
            slot.lock.release()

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
        return entry if time.monotonic() - entry[0] < self._policy.resolve_ttl() else None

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
        started = time.monotonic()
        value = await refresh()
        if cache_ok(value) and not slot.retired and (
            slot.entry is None or slot.entry[0] <= started
        ):
            slot.entry = (time.monotonic(), value)
        return value

    def _reclaim(self, key: K) -> None:
        """The one removal decision for *key*'s slot."""
        slot = self._slots.get(key)
        if slot is None:
            return
        if slot.retired or self._unused(slot):
            del self._slots[key]

    def _unused(self, slot: _Slot[V]) -> bool:
        if slot.lock.locked() or slot.waiters:
            return False
        if any(not task.done() for task in slot.live):
            return False
        if slot.entry is None:
            return True
        horizon = self._policy.resolve_ttl() * self._policy.eviction_ttl_multiple
        return time.monotonic() - slot.entry[0] >= horizon
