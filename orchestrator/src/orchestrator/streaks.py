"""StreakCounter/StreakRegistry — the orchestrator's consecutive-tick streaks plus GC.

``StreakCounter`` is the orchestrator's specialisation of the shared
consecutive-failure primitive ``shared/src/shared/streak.py::KeyedStreaks``
(plans/review-all-s14-shared-leaves-prd.md, leaf ο, decision 11 and
invariant I7).  Its counts live in a private ``KeyedStreaks``; on top of
them it layers a last-seen cause (a changed cause ends the run), a
first-seen stamp for measuring a run's age, and an escalation mark.  Keys
are any hashable: a task id, a ``(task_id, dep)`` tuple, or ``None`` for a
pool- or service-global counter.

Threshold rule: a counter built with a FIXED threshold reports
KeyedStreaks' fire-once ``StreakStep.fired`` from :meth:`StreakCounter.failure`,
true exactly at the failure that reaches the threshold in each run.  A
counter built without one has no ``failure()``: calling it raises
``ValueError``, because a ``fired`` that can never be true would be a silent
alarm.  Its call site owns the threshold (usually hot-reloadable config, or a
re-file-under-dedup rule) and compares ``bump()``'s count against the value it
reads live, so a reload is never baked into a stale construction-time value
(task 2124).

Membership is an insertion-ordered index over all four layers, so
:meth:`StreakCounter.holds` is O(1) and :meth:`StreakCounter.tracked_in_order`
lists keys in the order they first gained state (a key whose run ended and
restarted moves to the end).

``StreakRegistry`` owns GC only: one sweep over every registered counter,
dropping the keys of stale/terminal tasks.  Fire/escalate/resolve decisions
stay at the call sites.  See plans/supervision-quick-fixes-prd.md task
epsilon and task 2124.
"""

from __future__ import annotations

import logging
import sys
from collections.abc import Awaitable, Callable, Hashable, Iterable
from typing import Any, Generic, TypeVar

from shared.streak import KeyedStreaks, StreakStep

logger = logging.getLogger(__name__)

#: The threshold a caller-owned counter hands KeyedStreaks: no run reaches it,
#: so ``fired`` is never true and the call site compares the count itself.
_NEVER_REACHED = sys.maxsize

K = TypeVar('K', bound=Hashable)


class StreakCounter(Generic[K]):
    """One family of consecutive-tick streaks, keyed by any hashable.

    ``key_fn`` extracts the task-id component of a key for :meth:`gc`
    (identity for str keys, ``lambda k: k[0]`` for ``(task_id, dep)``
    tuples), so a sweep drops exactly the entries of stale tasks.
    """

    def __init__(
        self,
        *,
        threshold: int | None = None,
        key_fn: Callable[[Any], Any] = lambda k: k,
    ) -> None:
        self.key_fn = key_fn
        self._fixed_threshold = threshold is not None
        self._streaks: KeyedStreaks[K] = KeyedStreaks(
            threshold=_NEVER_REACHED if threshold is None else threshold,
        )
        self._causes: dict[K, str] = {}
        self._stamps: dict[K, float] = {}
        self._escalated: set[K] = set()
        #: Every key holding state in any layer, in first-gained order.  Kept
        #: in step by every method that adds or drops state.
        self._order: dict[K, None] = {}

    # -- count layer -----------------------------------------------------

    def failure(self, key: K) -> StreakStep:
        """Extend ``key``'s run by one; ``fired`` only at the threshold's crossing.

        Raises:
            ValueError: the counter was built without a threshold.
        """
        if not self._fixed_threshold:
            raise ValueError(
                'StreakCounter.failure().fired needs a fixed threshold; this '
                "counter has none, so compare bump()'s count against your live "
                'threshold instead'
            )
        self._order.setdefault(key, None)
        return self._streaks.failure(key)

    def bump(self, key: K) -> int:
        """Extend ``key``'s run by one and return the new count."""
        self._order.setdefault(key, None)
        return self._streaks.failure(key).count

    def value(self, key: K) -> int:
        """``key``'s current run length; 0 when it has none."""
        return self._streaks.count(key)

    def clear(self, key: K) -> None:
        """End ``key``'s run and drop its cause, stamp and escalation mark."""
        self._streaks.success(key)
        self._causes.pop(key, None)
        self._stamps.pop(key, None)
        self._escalated.discard(key)
        self._order.pop(key, None)

    # -- cause layer -----------------------------------------------------

    def touch(self, key: K, *, cause: str) -> int:
        """Extend ``key``'s run under ``cause``; a changed cause ends the run first.

        The first touch, and any touch whose cause differs from the last
        one seen, starts a fresh run at 1 (dropping the old run's stamp and
        escalation mark), so the count always reflects one cause.
        """
        if self._causes.get(key) != cause:
            self.clear(key)
        self._causes[key] = cause
        return self.bump(key)

    def cause(self, key: K) -> str | None:
        """The cause of ``key``'s current run, or None when it has none."""
        return self._causes.get(key)

    # -- first-seen layer ------------------------------------------------

    def stamp(self, key: K, now: float) -> float:
        """Anchor ``key``'s run at ``now`` once; later calls return the first anchor.

        A stamped key is tracked even at count 0, until :meth:`clear`.
        """
        self._order.setdefault(key, None)
        return self._stamps.setdefault(key, now)

    def age(self, key: K, now: float) -> float:
        """``now`` minus ``key``'s anchor, or 0.0 when it is unstamped."""
        anchor = self._stamps.get(key)
        return 0.0 if anchor is None else now - anchor

    # -- escalation layer ------------------------------------------------

    def mark_escalated(self, key: K) -> None:
        """Record that ``key`` currently has an open escalation."""
        self._order.setdefault(key, None)
        self._escalated.add(key)

    def is_escalated(self, key: K) -> bool:
        """Whether ``key`` currently has an open escalation."""
        return key in self._escalated

    def escalated_keys(self) -> frozenset[K]:
        """The keys currently marked escalated, as a read-only snapshot."""
        return frozenset(self._escalated)

    # -- whole-counter views ---------------------------------------------

    def holds(self, key: K) -> bool:
        """Whether ``key`` holds any state (count, cause, stamp or mark); O(1)."""
        return key in self._order

    def tracked(self) -> frozenset[K]:
        """Every key holding any state (count, cause, stamp or mark), as a snapshot."""
        return frozenset(self._order)

    def tracked_in_order(self) -> tuple[K, ...]:
        """:meth:`tracked`'s keys in the order each first gained state."""
        return tuple(self._order)

    def gc(self, stale_ids: Iterable[Any]) -> None:
        """Drop every key whose ``key_fn``-extracted task id is in ``stale_ids``."""
        stale = stale_ids if isinstance(stale_ids, (set, frozenset)) else set(stale_ids)

        def keep(key: K) -> bool:
            return self.key_fn(key) not in stale

        self._streaks.retain(keep)
        for layer in (self._causes, self._stamps):
            for key in [k for k in layer if not keep(k)]:
                del layer[key]
        self._escalated = {k for k in self._escalated if keep(k)}
        self._order = {k: None for k in self._order if keep(k)}


class StreakRegistry:
    """Registry of StreakCounters swept together on every GC tick.

    Replaces the manual per-dict enumeration previously duplicated at each
    GC call site in ``Scheduler.acquire_next`` with one consolidated sweep,
    e.g. ``await registry.gc(_stale_ids, extra={'starvation': _non_eligible})``.
    The registry owns GC ONLY — counting and fire/escalate/resolve decisions
    stay with the counters and their call sites.
    """

    def __init__(self) -> None:
        self._counters: dict[str, tuple[StreakCounter[Any], Callable[[Any], Awaitable[None]] | None]] = {}

    def register(
        self,
        name: str,
        counter: StreakCounter[Any],
        *,
        on_gc: Callable[[Any], Awaitable[None]] | None = None,
    ) -> None:
        """Register ``counter`` under ``name`` for future ``gc()`` sweeps.

        ``on_gc``, if given, is awaited once per currently-escalated key
        being cleared by a sweep (see ``gc()``) — mirrors the starvation
        watchdog's resolve-then-discard GC behaviour.
        """
        self._counters[name] = (counter, on_gc)

    def tracked(self) -> dict[str, frozenset[Any]]:
        """Each registered counter's tracked keys, by registered name."""
        return {name: counter.tracked() for name, (counter, _) in self._counters.items()}

    async def gc(
        self,
        stale_ids: Iterable[Any],
        *,
        extra: dict[str, Iterable[Any]] | None = None,
        overrides: dict[str, Iterable[Any]] | None = None,
    ) -> None:
        """Sweep every registered counter, dropping stale (+ extra) ids.

        Each counter's sweep set is ``stale_ids``, unioned with
        ``extra[name]`` when the counter's registered name is a key in
        ``extra`` (e.g. the starvation counter's non-eligible-status ids).

        ``overrides`` is the sibling REPLACE/NARROW knob to ``extra``'s
        UNION: when a counter's registered name is a key in ``overrides``,
        its sweep set is ``set(overrides[name])`` — ignoring both the base
        ``stale_ids`` and any ``extra`` union for that counter. An empty
        override therefore sweeps nothing for that counter (it hits the
        ``if not sweep_ids: continue`` short-circuit below). ``overrides``
        takes precedence over ``extra`` for the same name, and only ever
        narrows the caller-supplied override set — it never widens beyond
        it. ``overrides=None`` (the default) is byte-identical to the prior
        base-stale/extra-only behaviour.

        For a counter registered with ``on_gc``, the callback is awaited
        once for every key in ``counter.escalated_keys()`` whose ``key_fn``-
        extracted task-id falls in that counter's sweep set — BEFORE the
        counter itself is cleared, so the callback still observes the
        pre-GC state. A raising callback is logged and does not abort the
        sweep or skip clearing that key.
        """
        base_stale = stale_ids if isinstance(stale_ids, (set, frozenset)) else set(stale_ids)
        extra = extra or {}
        overrides = overrides or {}
        for name, (counter, on_gc) in self._counters.items():
            if name in overrides:
                sweep_ids = set(overrides[name])
            elif name in extra:
                sweep_ids = base_stale | set(extra[name])
            else:
                sweep_ids = base_stale
            if not sweep_ids:
                continue
            if on_gc is not None:
                cleared_escalated = [
                    key for key in counter.escalated_keys() if counter.key_fn(key) in sweep_ids
                ]
                for key in cleared_escalated:
                    try:
                        await on_gc(key)
                    except Exception:
                        logger.warning(
                            'StreakRegistry on_gc callback for counter=%r key=%r '
                            'raised — continuing GC normally',
                            name,
                            key,
                            exc_info=True,
                        )
            counter.gc(sweep_ids)
