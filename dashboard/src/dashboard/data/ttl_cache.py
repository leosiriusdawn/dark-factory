"""The dashboard's single-flight, short-TTL cache, one slot per key, its policy fixed at construction.

A warm entry is served with no lock. A cold or expired one is refreshed by
one caller while the rest wait on that key's lock and re-check freshness.
Every wait is bounded by :attr:`CachePolicy.lock_acquire_timeout_seconds`.
"""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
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


class TTLCache(Generic[V, K]):
    """Single-flight, short-TTL cache keyed by any hashable."""

    def __init__(self, policy: CachePolicy) -> None:
        if not isinstance(policy, CachePolicy):
            raise TypeError(f'TTLCache takes a CachePolicy, got {type(policy).__name__}')
        self._policy = policy

    def key_state(self, key: K) -> KeyState:
        """*key*'s state, read without changing anything."""
        del key
        return _COLD
