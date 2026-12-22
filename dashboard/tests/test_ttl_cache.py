"""Tests for dashboard.data.ttl_cache: the dashboard's single-flight TTL cache.

Driven only through the module's public seams: CachePolicy, TTLCache's
get_fresh / get_or_refresh / key_state / clear / cancel_live_bypasses / policy,
reap_detached_refreshes, and CacheRegistry with install_caches / caches.
key_state is the observation seam, so no test reads a private attribute of the
cache or of an asyncio object. A test that needs a short lock bound or rewarn
interval builds a CachePolicy with it.
"""

from __future__ import annotations

import asyncio
import contextlib
import dataclasses
import gc
import logging
import os
import sys
import threading
import time
from collections import Counter
from collections.abc import Awaitable, Callable, Iterator
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pytest
import shared
from _dashboard_helpers import WedgedBypass, drain, wedge_one_bypass
from shared.testing_fake_clock import FakeClock
from shared.testing_own_time import run_on_own_time
from shared.testing_virtual_clock import virtual_clock_test

import dashboard.data.ttl_cache as ttl_cache_module
from dashboard.data import shutdown_reap
from dashboard.data.datum import Datum, DatumState
from dashboard.data.ttl_cache import (
    ANALYTICS_POLICY,
    DEFAULT_LOCK_ACQUIRE_TIMEOUT_SECONDS,
    DEFAULT_REWARN_EVERY,
    ESCALATION_CORPUS_POLICY,
    LINEAGE_FAILED_READS_POLICY,
    LINEAGE_POLICY,
    MEMORY_EVALS_POLICY,
    PRD_DOCUMENTS_POLICY,
    SCHEDULER_POLICY,
    SCHEDULER_STATE_POLICY,
    TASK_ACTIVITY_POLICY,
    TASK_LOOKUP_POLICY,
    TASK_SNAPSHOT_POLICY,
    CachePolicy,
    CacheRegistry,
    KeyState,
    SlotPhase,
    TTLCache,
    caches,
    install_caches,
    reap_detached_refreshes,
)

pytestmark = pytest.mark.medium

_PROBE_OWN_TIME_BUDGET_SECS = 60.0
"""A fresh interpreter importing ttl_cache, bounded by the child's own time rather than the host's wall clock."""


# ── the policy contract ─────────────────────────────────────────────────

_POLICY_FIELDS = (
    'ttl_seconds',
    'lock_acquire_timeout_seconds',
    'max_live_bypasses_per_key',
    'rewarn_every',
    'eviction_ttl_multiple',
)


class TestCachePolicy:
    @pytest.mark.parametrize('field', _POLICY_FIELDS)
    @pytest.mark.parametrize('value', [0, -1])
    def test_a_field_that_is_not_positive_is_refused_naming_field_and_value(
        self, field, value,
    ):
        with pytest.raises(ValueError) as raised:
            dataclasses.replace(CachePolicy(ttl_seconds=60.0), **{field: value})
        message = str(raised.value)
        assert field in message, f'the refusal must name the field {field!r}: {message!r}'
        assert repr(value) in message, (
            f'the refusal must name the offending value {value!r}: {message!r}'
        )

    def test_boundary_row_6_a_zero_ttl_is_refused(self):
        with pytest.raises(ValueError) as raised:
            CachePolicy(ttl_seconds=0)
        assert 'ttl_seconds' in str(raised.value)
        assert '0' in str(raised.value)

    def test_a_nan_is_refused(self):
        with pytest.raises(ValueError, match='lock_acquire_timeout_seconds'):
            CachePolicy(ttl_seconds=60.0, lock_acquire_timeout_seconds=float('nan'))

    def test_a_policy_from_ttl_alone_takes_the_documented_defaults(self):
        policy = CachePolicy(ttl_seconds=60.0)
        assert DEFAULT_LOCK_ACQUIRE_TIMEOUT_SECONDS == 15.0
        assert DEFAULT_REWARN_EVERY == 100
        assert policy.lock_acquire_timeout_seconds == DEFAULT_LOCK_ACQUIRE_TIMEOUT_SECONDS
        assert policy.max_live_bypasses_per_key == 3
        assert policy.rewarn_every == DEFAULT_REWARN_EVERY
        assert policy.eviction_ttl_multiple == 4
        assert policy.clock is time.monotonic, (
            'a policy built from its TTL alone measures time on the monotonic clock'
        )

    def test_the_clock_is_not_a_checked_field(self):
        readings: list[None] = []

        def before_the_epoch() -> float:
            readings.append(None)
            return -5.0

        policy = CachePolicy(ttl_seconds=60.0, clock=before_the_epoch)
        assert policy.clock is before_the_epoch, (
            'a clock is a time source, not a quantity: no > 0 check applies to it'
        )
        assert readings == [], 'a clock must not be read at construction'

    def test_a_policy_is_frozen(self):
        policy = CachePolicy(ttl_seconds=60.0)
        pytest.raises(
            dataclasses.FrozenInstanceError, setattr, policy, 'ttl_seconds', 1.0,
        )

    def test_a_callable_ttl_is_refused_naming_the_field(self):
        """A TTL is a number; a test makes time pass through the policy's clock instead."""
        def one_second() -> float:
            return 1.0

        a_callable: Any = one_second
        with pytest.raises(TypeError) as raised:
            CachePolicy(ttl_seconds=a_callable)
        assert 'ttl_seconds' in str(raised.value)

    @pytest.mark.parametrize('field', _POLICY_FIELDS)
    def test_a_field_that_is_not_a_number_is_refused_naming_field_and_value(self, field):
        not_a_number: Any = '60'
        with pytest.raises(TypeError) as raised:
            dataclasses.replace(CachePolicy(ttl_seconds=60.0), **{field: not_a_number})
        message = str(raised.value)
        assert field in message, f'the refusal must name the field {field!r}: {message!r}'
        assert repr(not_a_number) in message, (
            f'the refusal must name the offending value: {message!r}'
        )

    def test_an_unseen_key_reads_cold(self):
        cache: TTLCache[int] = TTLCache(CachePolicy(ttl_seconds=60.0))
        assert cache.key_state('never-seen') == KeyState(
            phase=SlotPhase.COLD,
            age_seconds=None,
            waiters=0,
            live_bypasses=0,
            bypass_streak=0,
        )


# ── the core cache: fresh hits, single flight, clear, eviction ──────────


def _never(_value: object) -> bool:
    return False


class _Counted:
    """A refresh that counts its runs and how many ran at once, optionally gated."""

    def __init__(self, value: object = 'value', *, gate: asyncio.Event | None = None):
        self.value = value
        self.gate = gate
        self.entered = asyncio.Event()
        self.calls = 0
        self.running = 0
        self.peak = 0

    async def __call__(self) -> object:
        self.calls += 1
        self.running += 1
        self.peak = max(self.peak, self.running)
        try:
            self.entered.set()
            if self.gate is not None:
                await self.gate.wait()
            await asyncio.sleep(0)  # yield, so an overlapping refresh would be seen
            return self.value
        finally:
            self.running -= 1


class TestCoreCache:
    async def test_a_second_call_within_the_ttl_does_not_refresh(self):
        cache: TTLCache[object] = TTLCache(CachePolicy(ttl_seconds=60.0))
        refresh = _Counted({'v': 1})

        first = await cache.get_or_refresh('k', refresh)
        second = await cache.get_or_refresh('k', refresh)

        assert refresh.calls == 1, 'a warm entry must be served without a refresh'
        assert first == second == {'v': 1}
        state = cache.key_state('k')
        assert state.phase is SlotPhase.FRESH
        assert isinstance(state.age_seconds, float) and state.age_seconds >= 0

    async def test_freshness_and_age_are_measured_on_the_policys_clock(self, fake_clock):
        cache: TTLCache[object] = TTLCache(CachePolicy(ttl_seconds=10.0, clock=fake_clock))
        refresh = _Counted()
        await cache.get_or_refresh('k', refresh)

        fake_clock.advance(9.5)
        state = cache.key_state('k')
        assert state.phase is SlotPhase.FRESH, 'inside the TTL on the policy clock'
        assert state.age_seconds == 9.5, 'the age is the policy clock\'s advance, exactly'
        assert cache.get_fresh('k') == 'value'

        fake_clock.advance(0.5)
        state = cache.key_state('k')
        assert state.phase is SlotPhase.STALE, 'a TTL reached on the policy clock is stale'
        assert state.age_seconds == 10.0
        assert cache.get_fresh('k') is None
        await cache.get_or_refresh('k', refresh)
        assert refresh.calls == 2, 'a stale entry must be refreshed by the next call'
        assert cache.key_state('k') == KeyState(
            phase=SlotPhase.FRESH, age_seconds=0.0, waiters=0, live_bypasses=0, bypass_streak=0,
        ), 'the refresh is stamped on the policy clock too'

    async def test_concurrent_cold_callers_run_one_refresh(self):
        cache: TTLCache[object] = TTLCache(CachePolicy(ttl_seconds=60.0))
        refresh = _Counted(gate=asyncio.Event())
        callers = [asyncio.create_task(cache.get_or_refresh('k', refresh)) for _ in range(3)]

        await refresh.entered.wait()
        await asyncio.sleep(0)
        state = cache.key_state('k')
        assert state.phase is SlotPhase.REFRESHING
        assert state.waiters == 2, 'the two callers queued behind the refresh are its waiters'

        assert refresh.gate is not None
        refresh.gate.set()
        assert await asyncio.gather(*callers) == ['value'] * 3
        assert refresh.calls == 1, 'only the first cold caller may refresh'
        state = cache.key_state('k')
        assert state.phase is SlotPhase.FRESH
        assert state.waiters == 0

    async def test_a_non_cacheable_result_stores_nothing_and_callers_refresh_in_turn(self):
        cache: TTLCache[object] = TTLCache(CachePolicy(ttl_seconds=60.0))
        refresh = _Counted({'offline': True}, gate=asyncio.Event())
        callers = [
            asyncio.create_task(cache.get_or_refresh('k', refresh, cache_ok=_never))
            for _ in range(3)
        ]

        await refresh.entered.wait()
        assert refresh.gate is not None
        refresh.gate.set()
        assert await asyncio.gather(*callers) == [{'offline': True}] * 3

        assert refresh.calls == 3, 'a non-cacheable result is never handed to the next waiter'
        assert refresh.peak == 1, 'the per-key lock still serialises the refreshes'
        assert cache.key_state('k').phase is SlotPhase.COLD

    async def test_clear_forces_a_refetch_and_drops_every_key_to_cold(self):
        cache: TTLCache[object] = TTLCache(CachePolicy(ttl_seconds=60.0))
        refresh = _Counted()
        await cache.get_or_refresh('a', refresh)
        await cache.get_or_refresh('b', refresh)

        cache.clear()

        assert cache.key_state('a').phase is SlotPhase.COLD
        assert cache.key_state('b').phase is SlotPhase.COLD
        await cache.get_or_refresh('a', refresh)
        assert refresh.calls == 3, 'clear() must force the next call to refresh'

    async def test_a_refresh_in_flight_at_clear_lands_nowhere(self):
        cache: TTLCache[object] = TTLCache(CachePolicy(ttl_seconds=60.0))
        in_flight = _Counted('before clear', gate=asyncio.Event())
        caller = asyncio.create_task(cache.get_or_refresh('k', in_flight))
        await in_flight.entered.wait()

        cache.clear()
        assert cache.key_state('k').phase is SlotPhase.COLD
        assert in_flight.gate is not None
        in_flight.gate.set()
        assert await caller == 'before clear', 'the caller still gets its own read'

        assert cache.key_state('k').phase is SlotPhase.COLD, (
            'a refresh started before clear() must not repopulate the cache'
        )
        after = _Counted('after clear')
        assert await cache.get_or_refresh('k', after) == 'after clear'
        assert after.calls == 1

    @pytest.mark.parametrize('n_keys', [1, 50, 400])
    async def test_key_space_is_bounded_by_disuse(self, n_keys, fake_clock):
        ttl = 60.0
        policy = CachePolicy(ttl_seconds=ttl, clock=fake_clock)
        cache: TTLCache[object] = TTLCache(policy)
        refresh = _Counted()
        for i in range(n_keys):
            await cache.get_or_refresh(f'root|o={i}', refresh)

        fake_clock.advance(ttl * policy.eviction_ttl_multiple)
        await cache.get_or_refresh('a new key', refresh)

        stale = [
            i for i in range(n_keys)
            if cache.key_state(f'root|o={i}').phase is not SlotPhase.COLD
        ]
        assert stale == [], (
            f'a cold miss must reclaim every key past the eviction horizon; kept {stale[:5]}'
        )

    async def test_a_sweep_never_drops_a_still_servable_entry(self):
        cache: TTLCache[object] = TTLCache(CachePolicy(ttl_seconds=60.0))
        refresh = _Counted()
        await cache.get_or_refresh('keep-me', refresh)

        await cache.get_or_refresh('other', refresh)

        assert cache.key_state('keep-me').phase is SlotPhase.FRESH
        assert cache.get_fresh('keep-me') == 'value'

    async def test_a_sweep_drops_a_value_past_the_horizon_even_while_its_key_is_busy(
        self, fake_clock,
    ):
        """A value past ``ttl * eviction_ttl_multiple`` is gone, even from a slot whose lock is held."""
        ttl = 60.0
        policy = CachePolicy(ttl_seconds=ttl, clock=fake_clock)
        cache: TTLCache[object] = TTLCache(policy)
        await cache.get_or_refresh('k', _Counted('old'))
        fake_clock.advance(ttl * policy.eviction_ttl_multiple)
        assert cache.key_state('k').age_seconds is not None, 'precondition: the old value is held'
        refreshing = _Counted('new', gate=asyncio.Event())
        caller = asyncio.create_task(cache.get_or_refresh('k', refreshing))
        await refreshing.entered.wait()  # its sweep ran past the horizon

        state = cache.key_state('k')
        assert state.phase is SlotPhase.REFRESHING, 'the slot stays: its lock is held'
        assert state.age_seconds is None, (
            'a value past the eviction horizon must be dropped even while its key is busy'
        )
        assert refreshing.gate is not None
        refreshing.gate.set()
        assert await caller == 'new'
        assert cache.get_fresh('k') == 'new'

    async def test_a_sweep_never_reclaims_a_slot_a_caller_still_needs(self, fake_clock):
        """The released-but-not-yet-resumed window: the lock reads free while a waiter is woken.

        This test's own coroutine is the lock holder, so the code after its
        ``get_or_refresh`` returns runs before the woken waiter resumes. The
        cold miss on 'other' never yields, so its sweep runs in that window too.
        """
        ttl = 60.0
        policy = CachePolicy(ttl_seconds=ttl, clock=fake_clock)
        cache: TTLCache[object] = TTLCache(policy)
        refresh = _Counted('offline', gate=asyncio.Event())

        async def queue_a_waiter_then_release() -> asyncio.Task[object]:
            await refresh.entered.wait()
            waiter = asyncio.create_task(cache.get_or_refresh('k', refresh, cache_ok=_never))
            await asyncio.sleep(0)
            assert cache.key_state('k').waiters == 1, 'precondition: the waiter is queued'
            assert refresh.gate is not None
            refresh.gate.set()
            return waiter

        releaser = asyncio.create_task(queue_a_waiter_then_release())
        assert await cache.get_or_refresh('k', refresh, cache_ok=_never) == 'offline'

        fake_clock.advance(ttl * policy.eviction_ttl_multiple)

        async def instant() -> object:
            return 'other'

        await cache.get_or_refresh('other', instant)
        state = cache.key_state('k')
        assert state.phase is SlotPhase.REFRESHING, (
            f'a slot with a woken waiter must survive the sweep; got {state}'
        )
        assert state.waiters == 1

        waiter = await releaser
        later = asyncio.create_task(cache.get_or_refresh('k', refresh, cache_ok=_never))
        await asyncio.gather(waiter, later)
        assert refresh.calls == 3
        assert refresh.peak == 1, 'a later caller must never refresh alongside the woken waiter'

    @virtual_clock_test
    async def test_a_late_refresh_does_not_overwrite_a_value_stamped_after_it_started(self):
        cache: TTLCache[object] = TTLCache(
            CachePolicy(ttl_seconds=60.0, lock_acquire_timeout_seconds=0.05),
        )
        late = _Counted('old', gate=asyncio.Event())
        holder = asyncio.create_task(cache.get_or_refresh('k', late))
        await late.entered.wait()

        assert await cache.get_or_refresh('k', _Counted('new')) == 'new', (
            'a caller that outwaits the lock bound refreshes without the lock'
        )
        assert late.gate is not None
        late.gate.set()
        assert await holder == 'old'

        assert cache.get_fresh('k') == 'new', (
            'a refresh that started before the stored value must not overwrite it'
        )


# ── bounded waits and the bypass ─────────────────────────────────────────

_BOUND = 0.05
_CACHE_LOGGER = 'dashboard.data.ttl_cache'


def _bounded(
    *,
    ttl_seconds: float = 60.0,
    max_live_bypasses_per_key: int = CachePolicy.max_live_bypasses_per_key,
    clock: Callable[[], float] = time.monotonic,
) -> CachePolicy:
    """A policy with a short lock bound, for a test on the virtual clock."""
    return CachePolicy(
        ttl_seconds=ttl_seconds,
        lock_acquire_timeout_seconds=_BOUND,
        max_live_bypasses_per_key=max_live_bypasses_per_key,
        rewarn_every=3,
        clock=clock,
    )


class _PerCall:
    """A refresh whose every call parks on its own gate, released by call index.

    Records each call's entry on the loop clock, and each call that observed
    its own cancellation.
    """

    def __init__(self) -> None:
        self.gates: list[asyncio.Event] = []
        self.started_at: list[float] = []
        self.cancelled: list[int] = []

    @property
    def calls(self) -> int:
        return len(self.gates)

    async def __call__(self) -> str:
        index = len(self.gates)
        gate = asyncio.Event()
        self.gates.append(gate)
        self.started_at.append(asyncio.get_running_loop().time())
        try:
            await gate.wait()
        except asyncio.CancelledError:
            self.cancelled.append(index)
            raise
        return f'call-{index}'


async def _named_refresh() -> str:
    """A refresh with a stable ``__qualname__`` for the log assertions."""
    return 'named'


async def _hold(cache: TTLCache[object], key: str) -> asyncio.Task[object]:
    """Start a caller that takes *key*'s lock and never returns, its result never stored."""
    wedge = _Counted(gate=asyncio.Event())
    holder = asyncio.create_task(cache.get_or_refresh(key, wedge, cache_ok=_never))
    await wedge.entered.wait()
    return holder


async def _bypass_times(cache: TTLCache[object], key: str, n: int) -> None:
    """Make *n* callers in turn outwait *key*'s held lock, each storing nothing."""
    for _ in range(n):
        assert await cache.get_or_refresh(key, _named_refresh, cache_ok=_never) == 'named'


async def _drain(*tasks: asyncio.Task[object]) -> None:
    for task in tasks:
        task.cancel()
    await asyncio.gather(*tasks, return_exceptions=True)


def _cache_records(caplog: pytest.LogCaptureFixture) -> list[logging.LogRecord]:
    return [r for r in caplog.records if r.name == _CACHE_LOGGER]


class TestBoundedWaits:
    @virtual_clock_test
    async def test_a_wedged_holder_does_not_wedge_the_next_caller(self):
        cache: TTLCache[object] = TTLCache(_bounded())
        holder = await _hold(cache, 'k')
        healing = _Counted('healed', gate=asyncio.Event())
        second = asyncio.create_task(cache.get_or_refresh('k', healing))

        await asyncio.sleep(_BOUND * 2)
        assert healing.calls == 1, 'the second caller must refresh past the held lock'
        assert cache.key_state('k').phase is SlotPhase.BYPASSING

        assert healing.gate is not None
        healing.gate.set()
        assert await second == 'healed'
        state = cache.key_state('k')
        assert state.phase is SlotPhase.FRESH, 'a bypassed result is cached like any other'
        assert state.live_bypasses == 0, 'a completed bypass stops counting at once'

        loop = asyncio.get_running_loop()
        before = loop.time()
        later = _Counted('unused')
        assert await cache.get_or_refresh('k', later) == 'healed'
        assert await cache.get_or_refresh('other', _Counted('o')) == 'o'
        assert later.calls == 0
        assert loop.time() == before, (
            'a later caller of the wedged key, and any caller of another key, is served at once'
        )
        await _drain(holder)

    @virtual_clock_test
    async def test_a_timed_out_waiter_serves_a_value_that_landed_while_it_waited(self):
        cache: TTLCache[object] = TTLCache(_bounded())
        holder = await _hold(cache, 'k')
        first = asyncio.create_task(cache.get_or_refresh('k', _Counted('landed')))
        await asyncio.sleep(_BOUND / 5)
        waiter_refresh = _Counted('refreshed')
        waiter = asyncio.create_task(cache.get_or_refresh('k', waiter_refresh))

        assert await first == 'landed'
        assert await waiter == 'landed', 'a timed-out waiter re-checks freshness first'
        assert waiter_refresh.calls == 0
        await _drain(holder)

    @virtual_clock_test
    async def test_a_timed_out_waiter_with_nothing_stored_runs_its_own_refresh(self):
        cache: TTLCache[object] = TTLCache(_bounded())
        holder = await _hold(cache, 'k')
        refresh = _Counted('refreshed')

        assert await cache.get_or_refresh('k', refresh) == 'refreshed'
        assert refresh.calls == 1
        await _drain(holder)

    @virtual_clock_test
    async def test_many_timed_out_callers_share_one_bypass(self):
        cache: TTLCache[object] = TTLCache(_bounded())
        holder = await _hold(cache, 'k')
        shared = _Counted('shared', gate=asyncio.Event())
        callers = [asyncio.create_task(cache.get_or_refresh('k', shared)) for _ in range(5)]

        await asyncio.sleep(_BOUND * 1.5)
        assert shared.calls == 1, 'callers timing out together must share one bypass'
        state = cache.key_state('k')
        assert state.live_bypasses == 1
        assert state.waiters == 5, 'the creator and its four joiners all wait on the bypass'

        assert shared.gate is not None
        shared.gate.set()
        assert await asyncio.gather(*callers) == ['shared'] * 5
        await _drain(holder)

    @virtual_clock_test
    async def test_a_caller_never_waits_past_the_bound_on_a_bypass_it_did_not_start(
        self, caplog,
    ):
        cache: TTLCache[object] = TTLCache(_bounded())
        refresh = _PerCall()
        caplog.set_level(logging.DEBUG, logger=_CACHE_LOGGER)
        callers = [asyncio.create_task(cache.get_or_refresh('k', refresh))]
        await asyncio.sleep(0)
        callers.append(asyncio.create_task(cache.get_or_refresh('k', refresh)))
        await asyncio.sleep(_BOUND * 0.4)
        # This caller's lock wait ends while the first bypass is within its
        # bound, so it joins that bypass, and leaves it when the bypass's age
        # reaches the bound.
        callers.append(asyncio.create_task(cache.get_or_refresh('k', refresh)))
        await asyncio.sleep(_BOUND * 4)

        assert refresh.calls == 3
        assert refresh.started_at == pytest.approx([0.0, _BOUND, 2 * _BOUND], abs=1e-6), (
            'the third caller must start its own refresh exactly when the bypass it '
            'joined outlived the bound'
        )
        state = cache.key_state('k')
        assert state.live_bypasses == 2
        assert state.bypass_streak == 3, 'two lock timeouts and one inherited bypass'
        inherited = [r for r in _cache_records(caplog) if 'inherited' in r.getMessage()]
        assert len(inherited) == 1, [r.getMessage() for r in _cache_records(caplog)]
        assert '(3 consecutive)' in inherited[0].getMessage()
        await _drain(*callers)



def _raising_refresh(gate: asyncio.Event | None = None) -> Callable[[], Awaitable[object]]:
    """A refresh that raises, once *gate* is set when one is given."""

    async def refresh() -> object:
        if gate is not None:
            await gate.wait()
        raise RuntimeError('the refresh failed')

    return refresh


class TestARefreshThatRaises:
    @virtual_clock_test
    async def test_a_locked_refresh_that_raises_reaches_its_caller_and_frees_the_key(self):
        cache: TTLCache[object] = TTLCache(CachePolicy(ttl_seconds=60.0))

        with pytest.raises(RuntimeError, match='the refresh failed'):
            await cache.get_or_refresh('k', _raising_refresh())

        state = cache.key_state('k')
        assert state.phase is SlotPhase.COLD, f'a failed refresh stores nothing: {state}'
        assert state.waiters == 0
        loop = asyncio.get_running_loop()
        before = loop.time()
        after = _Counted('recovered')
        assert await cache.get_or_refresh('k', after) == 'recovered'
        assert after.calls == 1
        assert loop.time() == before, (
            'the failed refresh released the lock, so the next caller refreshes at once'
        )
        assert cache.key_state('k').bypass_streak == 0, 'no caller had to bypass'

    @virtual_clock_test
    async def test_a_bypass_that_raises_reaches_its_joiner_after_its_creator_left(self):
        cache: TTLCache[object] = TTLCache(_bounded())
        holder = await _hold(cache, 'k')
        gate = asyncio.Event()
        refresh = _raising_refresh(gate)
        creator = asyncio.create_task(cache.get_or_refresh('k', refresh))
        await asyncio.sleep(_BOUND * 0.5)
        joiner = asyncio.create_task(cache.get_or_refresh('k', refresh))
        # The creator's bypass starts at one bound; the joiner's lock wait ends
        # half a bound later, inside that bypass's bound, so it joins it.
        await asyncio.sleep(_BOUND * 1.2)
        state = cache.key_state('k')
        assert (state.live_bypasses, state.waiters) == (1, 2), (
            f'precondition: the creator and the joiner both wait on one bypass: {state}'
        )

        await _drain(creator)
        gate.set()
        with pytest.raises(RuntimeError, match='the refresh failed'):
            await joiner

        state = cache.key_state('k')
        assert state.live_bypasses == 0, 'a bypass that raised stops counting at once'
        assert state.waiters == 0
        await _drain(holder)

    @virtual_clock_test
    async def test_an_abandoned_bypass_that_raises_is_never_reported_unretrieved(self):
        loop = asyncio.get_running_loop()
        reported: list[dict[str, Any]] = []
        loop.set_exception_handler(lambda _loop, context: reported.append(context))
        cache: TTLCache[object] = TTLCache(_bounded())
        holder = await _hold(cache, 'k')
        gate = asyncio.Event()
        creator = asyncio.create_task(cache.get_or_refresh('k', _raising_refresh(gate)))
        await asyncio.sleep(_BOUND * 1.5)
        assert cache.key_state('k').live_bypasses == 1, 'precondition: the creator bypassed'

        await _drain(creator)
        gate.set()
        for _ in range(3):
            await asyncio.sleep(0)  # the bypass runs, raises, and its done-callback fires
        assert cache.key_state('k').live_bypasses == 0

        del creator
        gc.collect()
        assert reported == [], (
            'a bypass nobody is left to await still has its failure consumed, so '
            f'asyncio never reports it as never retrieved: {reported}'
        )
        await _drain(holder)

class TestLiveBypassCap:
    async def _to_the_cap(
        self, cache: TTLCache[object], refresh: _PerCall,
        advance: Callable[[float], Awaitable[None]], *, callers: int, key: str = 'k',
        cache_ok: Callable[[object], bool] | None = None, cap: int = 2,
    ) -> list[asyncio.Task[object]]:
        """A holder, then *callers* more arriving every 0.6 bound-windows, all wedging.

        It sleeps only through *advance*, the calling test's own sleep, written
        in that test's virtual_clock_test body so the clock it advances is the
        one the timing lint sees.
        """
        kwargs = {} if cache_ok is None else {'cache_ok': cache_ok}
        started = [asyncio.create_task(cache.get_or_refresh(key, refresh, **kwargs))]
        await advance(0)
        live_seen = []
        for _ in range(callers):
            started.append(asyncio.create_task(cache.get_or_refresh(key, refresh, **kwargs)))
            await advance(_BOUND * 0.6)
            live_seen.append(cache.key_state(key).live_bypasses)
        await advance(_BOUND * 3)
        live_seen.append(cache.key_state(key).live_bypasses)
        assert max(live_seen) <= cap, f'live bypasses exceeded the cap of {cap}: {live_seen}'
        return started

    @virtual_clock_test
    async def test_live_bypasses_never_exceed_the_cap_across_many_windows(self, caplog):
        cache: TTLCache[object] = TTLCache(_bounded(max_live_bypasses_per_key=2))
        refresh = _PerCall()
        caplog.set_level(logging.DEBUG, logger=_CACHE_LOGGER)
        callers = await self._to_the_cap(
            cache, refresh, lambda seconds: asyncio.sleep(seconds), callers=20,
        )

        assert refresh.calls == 3, 'the holder plus exactly two bypasses, however long it wedges'
        state = cache.key_state('k')
        assert state.phase is SlotPhase.AT_CAP
        assert state.live_bypasses == 2
        declined = [
            r for r in _cache_records(caplog)
            if 'declining to start another' in r.getMessage()
            or 'live-bypass cap' in r.getMessage()
        ]
        assert declined, 'declining a re-arm at the cap must be logged'
        await _drain(*callers)

    @virtual_clock_test
    async def test_at_the_cap_a_caller_joins_the_newest_live_bypass(self):
        cache: TTLCache[object] = TTLCache(_bounded(max_live_bypasses_per_key=2))
        refresh = _PerCall()
        callers = await self._to_the_cap(
            cache, refresh, lambda seconds: asyncio.sleep(seconds), callers=6,
        )

        refresh.gates[2].set()  # the newest bypass
        await asyncio.sleep(_BOUND / 10)
        settled = [task for task in callers if task.done()]
        assert len(settled) == len(callers) - 2, (
            'every caller but the holder and the first bypass creator rode the newest bypass'
        )
        assert {task.result() for task in settled} == {'call-2'}
        assert cache.key_state('k').phase is SlotPhase.FRESH

        refresh.gates[1].set()  # the older bypass lands late
        await asyncio.sleep(_BOUND / 10)
        assert cache.get_fresh('k') == 'call-2', 'the older bypass must not overwrite the newer'
        await _drain(*callers)

    @virtual_clock_test
    async def test_the_cap_is_per_key(self):
        cache: TTLCache[object] = TTLCache(_bounded(max_live_bypasses_per_key=2))
        refresh = _PerCall()
        callers = await self._to_the_cap(
            cache, refresh, lambda seconds: asyncio.sleep(seconds), callers=6, key='a',
        )
        assert cache.key_state('a').phase is SlotPhase.AT_CAP

        other = _PerCall()
        callers.append(asyncio.create_task(cache.get_or_refresh('b', other)))
        await asyncio.sleep(0)
        callers.append(asyncio.create_task(cache.get_or_refresh('b', other)))
        await asyncio.sleep(_BOUND * 1.5)
        assert other.calls == 2, 'a key at the cap must not stop another key bypassing'
        assert cache.key_state('b').phase is SlotPhase.BYPASSING
        await _drain(*callers)

    @virtual_clock_test
    async def test_a_finished_bypass_frees_a_cap_slot(self):
        cache: TTLCache[object] = TTLCache(_bounded(max_live_bypasses_per_key=2))
        refresh = _PerCall()
        callers = await self._to_the_cap(
            cache, refresh, lambda seconds: asyncio.sleep(seconds), callers=6,
            cache_ok=_never,
        )
        assert refresh.calls == 3

        refresh.gates[1].set()
        await asyncio.sleep(_BOUND / 10)
        assert cache.key_state('k').live_bypasses == 1, 'a finished bypass stops counting'

        callers.append(asyncio.create_task(cache.get_or_refresh('k', refresh, cache_ok=_never)))
        await asyncio.sleep(_BOUND * 3)
        assert refresh.calls == 4, 'the freed slot admits a new bypass'
        assert cache.key_state('k').live_bypasses == 2
        await _drain(*callers)


class TestBypassSweepsAndLogs:
    @virtual_clock_test
    async def test_a_bypass_sweep_reclaims_an_unrelated_ancient_key(self):
        # The cache's own clock, not the virtual loop's: the bypass below races
        # loop time, and only the TTL is meant to pass.
        clock = FakeClock()
        ttl = 60.0
        policy = _bounded(ttl_seconds=ttl, clock=clock)
        cache: TTLCache[object] = TTLCache(policy)
        await cache.get_or_refresh('ancient', _Counted())
        holder = await _hold(cache, 'k')
        clock.advance(ttl * policy.eviction_ttl_multiple)
        assert cache.key_state('ancient').phase is SlotPhase.STALE

        bypass = _Counted(gate=asyncio.Event())
        caller = asyncio.create_task(cache.get_or_refresh('k', bypass))
        await asyncio.sleep(_BOUND * 2)

        assert bypass.calls == 1, 'precondition: the caller took the bypass'
        assert cache.key_state('ancient').phase is SlotPhase.COLD, (
            'the bypass path sweeps too, so a wedged key does not starve reclamation'
        )
        await _drain(holder, caller)

    @virtual_clock_test
    async def test_the_first_bypass_warns_naming_the_key_and_the_refresh(self, caplog):
        cache: TTLCache[object] = TTLCache(_bounded())
        holder = await _hold(cache, 'k')
        caplog.set_level(logging.DEBUG, logger=_CACHE_LOGGER)

        await _bypass_times(cache, 'k', 1)

        [record] = _cache_records(caplog)
        assert record.levelno == logging.WARNING
        assert "'k'" in record.getMessage()
        assert '_named_refresh' in record.getMessage()
        await _drain(holder)

    @virtual_clock_test
    async def test_repeats_go_to_debug_with_a_warning_heartbeat(self, caplog):
        cache: TTLCache[object] = TTLCache(_bounded())
        holder = await _hold(cache, 'k')
        caplog.set_level(logging.DEBUG, logger=_CACHE_LOGGER)

        await _bypass_times(cache, 'k', 7)

        levels = [r.levelno for r in _cache_records(caplog)]
        w, d = logging.WARNING, logging.DEBUG
        assert levels == [w, d, w, d, d, w, d], (
            'WARNING opens the streak and every rewarn_every-th bypass; DEBUG otherwise'
        )
        assert cache.key_state('k').bypass_streak == 7
        await _drain(holder)

    @virtual_clock_test
    async def test_streaks_are_per_key(self, caplog):
        cache: TTLCache[object] = TTLCache(_bounded())
        holders = [await _hold(cache, 'a'), await _hold(cache, 'b')]
        caplog.set_level(logging.DEBUG, logger=_CACHE_LOGGER)

        await _bypass_times(cache, 'a', 2)
        await _bypass_times(cache, 'b', 1)

        b_records = [r for r in _cache_records(caplog) if "'b'" in r.getMessage()]
        assert [r.levelno for r in b_records] == [logging.WARNING], (
            "another key's streak must not demote this key's opening WARNING"
        )
        assert cache.key_state('a').bypass_streak == 2
        assert cache.key_state('b').bypass_streak == 1
        await _drain(*holders)

    @virtual_clock_test
    async def test_a_normal_acquisition_after_n_bypasses_logs_one_recovery(self, caplog):
        cache: TTLCache[object] = TTLCache(_bounded())
        gate = asyncio.Event()
        holding = _Counted(gate=gate)
        holder = asyncio.create_task(cache.get_or_refresh('k', holding, cache_ok=_never))
        await holding.entered.wait()
        await _bypass_times(cache, 'k', 4)
        gate.set()
        await holder
        caplog.set_level(logging.DEBUG, logger=_CACHE_LOGGER)

        await cache.get_or_refresh('k', _Counted())
        await cache.get_or_refresh('k', _Counted())

        recoveries = [r for r in _cache_records(caplog) if 'recovered' in r.getMessage()]
        assert len(recoveries) == 1
        assert recoveries[0].levelno == logging.WARNING
        assert 'after 4 consecutive' in recoveries[0].getMessage()
        assert cache.key_state('k').bypass_streak == 0

    @virtual_clock_test
    async def test_clear_resets_the_streak(self, caplog):
        cache: TTLCache[object] = TTLCache(_bounded())
        holder = await _hold(cache, 'k')
        await _bypass_times(cache, 'k', 2)

        cache.clear()
        assert cache.key_state('k').bypass_streak == 0
        caplog.set_level(logging.DEBUG, logger=_CACHE_LOGGER)
        await cache.get_or_refresh('k', _Counted())
        assert not [r for r in _cache_records(caplog) if 'recovered' in r.getMessage()]
        await _drain(holder)

    @virtual_clock_test
    async def test_a_streak_lives_as_long_as_its_slot(self, caplog):
        cache: TTLCache[object] = TTLCache(_bounded())
        holder = await _hold(cache, 'k')
        await _bypass_times(cache, 'k', 2)

        await cache.get_or_refresh('other', _Counted())
        assert cache.key_state('k').bypass_streak == 2, 'a held slot survives the sweep'

        await _drain(holder)
        await cache.get_or_refresh('another', _Counted())
        assert cache.key_state('k') == cache.key_state('never seen'), (
            'an unused slot is reclaimed with its streak'
        )

        holder = await _hold(cache, 'k')
        caplog.clear()
        caplog.set_level(logging.DEBUG, logger=_CACHE_LOGGER)
        await _bypass_times(cache, 'k', 1)
        [record] = _cache_records(caplog)
        assert record.levelno == logging.WARNING, 'the next bypass re-opens the streak'
        assert '(1 consecutive)' in record.getMessage()
        await _drain(holder)


class TestBoundaryRow5:
    @virtual_clock_test
    async def test_a_wedge_bypasses_caps_joins_heals_and_is_reaped(self):
        cache: TTLCache[object] = TTLCache(CachePolicy(
            ttl_seconds=1, lock_acquire_timeout_seconds=_BOUND, max_live_bypasses_per_key=2,
        ))
        refresh = _PerCall()
        caller_1 = asyncio.create_task(cache.get_or_refresh('k', refresh))
        await asyncio.sleep(0)
        # Caller 2's own request budget abandons its wait on the bypass it
        # started; the bypass runs on, shielded, and stays wedged.
        caller_2 = asyncio.create_task(
            asyncio.wait_for(cache.get_or_refresh('k', refresh), _BOUND * 1.6),
        )
        await asyncio.sleep(_BOUND * 1.2)
        assert cache.key_state('k').phase is SlotPhase.BYPASSING

        caller_3 = asyncio.create_task(cache.get_or_refresh('k', refresh))
        await asyncio.sleep(_BOUND * 1.2)
        assert refresh.calls == 3, 'caller 3 superseded the over-age bypass'
        assert cache.key_state('k').phase is SlotPhase.AT_CAP

        caller_4 = asyncio.create_task(cache.get_or_refresh('k', refresh))
        await asyncio.sleep(_BOUND * 1.2)
        assert refresh.calls == 3, 'caller 4 joined the newest live bypass'
        assert caller_2.done(), 'precondition: caller 2 abandoned its wait'

        refresh.gates[2].set()
        assert await caller_3 == await caller_4 == 'call-2'
        state = cache.key_state('k')
        assert state.phase is SlotPhase.FRESH
        assert state.waiters == 0
        assert state.live_bypasses == 1, 'the first bypass is still wedged'

        assert await reap_detached_refreshes() >= 1
        assert refresh.cancelled == [1], 'the wedged bypass observed its own cancellation'
        assert cache.key_state('k').live_bypasses == 0
        await _drain(caller_1, caller_2)


# ── the shutdown reap ────────────────────────────────────────────────────


def _refresh_that_raises_while_unwinding() -> tuple[
    Callable[[], Awaitable[Any]], asyncio.Event, asyncio.Event,
]:
    entered, cancelled, wedged = asyncio.Event(), asyncio.Event(), asyncio.Event()

    async def refresh() -> Any:
        entered.set()
        try:
            await wedged.wait()  # never set
        except asyncio.CancelledError:
            cancelled.set()
            raise RuntimeError('cleanup blew up while unwinding') from None
        raise AssertionError('unreachable: the wedged event is never set')

    return refresh, entered, cancelled


def _refresh_that_refuses_to_unwind() -> tuple[
    Callable[[], Awaitable[Any]], asyncio.Event, asyncio.Event,
]:
    entered, cancelled, wedged = asyncio.Event(), asyncio.Event(), asyncio.Event()

    async def refresh() -> Any:
        entered.set()
        try:
            await wedged.wait()  # never set
        except asyncio.CancelledError:
            cancelled.set()
            await asyncio.Event().wait()  # a cleanup that never finishes
        raise AssertionError('unreachable: the wedged event is never set')

    return refresh, entered, cancelled


class _ObservedCache(TTLCache[object]):
    """A cache that counts how often the reaper reaches it."""

    reached = 0

    async def cancel_live_bypasses(self) -> int:
        self.reached += 1
        return await super().cancel_live_bypasses()


_BOOM = 'this cache cannot be reaped'


class _ExplodingCache(TTLCache[object]):
    """A cache whose reap raises, enrolled through TTLCache.__init__ like any other."""

    async def cancel_live_bypasses(self) -> int:
        raise RuntimeError(_BOOM)


class TestReapDetachedRefreshes:
    @virtual_clock_test
    async def test_a_new_cache_is_reached_by_the_reaper(self):
        cache = _ObservedCache(_bounded())
        await reap_detached_refreshes()
        assert cache.reached == 1, 'every cache enrols itself, so no list can miss one'

    @virtual_clock_test
    async def test_the_reap_cancels_awaits_and_forgets_every_in_flight_bypass(self):
        cache: TTLCache[object] = TTLCache(_bounded())
        wedge = await wedge_one_bypass(cache, 'k')

        assert await reap_detached_refreshes() == 1
        assert wedge.cancelled.is_set(), (
            'the reap must await each cancellation, so the refresh has unwound by its return'
        )
        assert cache.key_state('k').live_bypasses == 0
        await drain(*wedge.callers)

    @virtual_clock_test
    async def test_a_reap_with_nothing_in_flight_returns_zero(self):
        TTLCache(_bounded())
        assert await reap_detached_refreshes() == 0

    @virtual_clock_test
    async def test_a_raising_unwind_neither_escapes_nor_strands_its_neighbour(self):
        cache: TTLCache[object] = TTLCache(_bounded())
        # Hostile first, so a reap that stopped at the first raiser would
        # leave its neighbour cancelled but never awaited.
        hostile = await wedge_one_bypass(cache, 'hostile', _refresh_that_raises_while_unwinding())
        polite = await wedge_one_bypass(cache, 'polite')

        assert await reap_detached_refreshes() == 2, (
            'a task that ended by raising still ended, so it is counted'
        )
        assert hostile.cancelled.is_set() and polite.cancelled.is_set()
        assert cache.key_state('hostile').live_bypasses == 0
        assert cache.key_state('polite').live_bypasses == 0
        await drain(*hostile.callers, *polite.callers)

    @virtual_clock_test
    async def test_a_cleanup_that_never_finishes_is_abandoned_and_not_counted(
        self, monkeypatch, caplog,
    ):
        monkeypatch.setattr(shutdown_reap, 'REAP_UNWIND_TIMEOUT_SECONDS', 0.2)
        cache: TTLCache[object] = TTLCache(_bounded())
        stuck = await wedge_one_bypass(cache, 'stuck', _refresh_that_refuses_to_unwind())
        polite = await wedge_one_bypass(cache, 'polite')
        loop = asyncio.get_running_loop()
        before = loop.time()

        with caplog.at_level(logging.WARNING):
            reaped = await reap_detached_refreshes()

        assert loop.time() - before == pytest.approx(0.2, abs=1e-6), (
            'the reap waits out REAP_UNWIND_TIMEOUT_SECONDS for the stuck cleanup, no longer'
        )
        assert reaped == 1, 'only the refresh that actually ended is counted'
        assert stuck.cancelled.is_set(), 'precondition: the stuck refresh saw its cancellation'
        abandoned = [r for r in caplog.records if 'did not unwind' in r.getMessage()]
        assert len(abandoned) == 1
        assert "'stuck'" in abandoned[0].getMessage(), 'the WARNING names the stuck key'
        await drain(*stuck.callers, *polite.callers)

    @virtual_clock_test
    async def test_one_failing_cache_neither_aborts_nor_silences_the_sweep(self, caplog):
        _exploder = _ExplodingCache(_bounded())
        healthy: TTLCache[object] = TTLCache(_bounded())
        wedge = await wedge_one_bypass(healthy, 'k')

        with caplog.at_level(logging.WARNING, logger=_CACHE_LOGGER):
            reaped = await reap_detached_refreshes()

        assert reaped == 1, 'the healthy cache is reaped whichever side of the exploder it is'
        assert wedge.cancelled.is_set()
        failures = [r for r in _cache_records(caplog) if r.exc_info is not None]
        assert len(failures) == 1, 'the cache that could not be reaped is recorded'
        assert _BOOM in caplog.text
        summaries = [r for r in _cache_records(caplog) if 'reaped 1 ' in r.getMessage()]
        assert len(summaries) == 1, 'the reaped-count WARNING survives a failing cache'
        await drain(*wedge.callers)
        del _exploder


def _wedge_on_a_loop_that_then_closes(cache: TTLCache[object], key: str) -> WedgedBypass:
    """Wedge one bypass for *key* on a loop in another thread, then close that loop.

    Its holder and caller are ended first, so the bypass task is the one
    thing left pending on the closed loop, the residue a finished
    ``TestClient`` loop leaves.
    """
    seeded: list[WedgedBypass] = []

    async def seed() -> None:
        wedge = await wedge_one_bypass(cache, key)
        await drain(*wedge.callers)
        seeded.append(wedge)

    def drive() -> None:
        loop = asyncio.new_event_loop()
        try:
            loop.run_until_complete(seed())
        finally:
            loop.close()

    thread = threading.Thread(target=drive)
    thread.start()
    thread.join()
    return seeded[0]


@contextlib.contextmanager
def _a_loop_running_in_another_thread() -> Iterator[asyncio.AbstractEventLoop]:
    """A live loop in its own thread, as a ``TestClient`` runs one; unwound on exit."""
    loop = asyncio.new_event_loop()
    thread = threading.Thread(target=loop.run_forever, daemon=True)
    thread.start()
    try:
        yield loop
    finally:
        async def unwind() -> None:
            others = [t for t in asyncio.all_tasks() if t is not asyncio.current_task()]
            await drain(*others)

        asyncio.run_coroutine_threadsafe(unwind(), loop).result()
        loop.call_soon_threadsafe(loop.stop)
        thread.join()
        loop.close()


class TestReapIsScopedToTheRunningLoop:
    """The running loop is a virtual one; the foreign loops run on real time in their own threads."""

    @virtual_clock_test
    async def test_a_bypass_on_a_closed_loop_is_dropped_and_not_counted(self):
        cache: TTLCache[object] = TTLCache(_bounded())
        foreign = _wedge_on_a_loop_that_then_closes(cache, 'from-a-dead-loop')
        assert cache.key_state('from-a-dead-loop').live_bypasses == 1, (
            'precondition: the dead loop left a pending bypass behind'
        )
        mine = await wedge_one_bypass(cache, 'on-this-loop')

        assert await reap_detached_refreshes() == 1, 'only the task on this loop is reapable'
        assert mine.cancelled.is_set()
        assert not foreign.cancelled.is_set(), (
            'cancelling a task on a closed loop only queues work onto a loop that never runs'
        )
        assert cache.key_state('from-a-dead-loop').live_bypasses == 0, (
            "a dead loop's residue must not count against the key's cap forever"
        )
        await drain(*mine.callers)

    @virtual_clock_test
    async def test_a_bypass_on_another_live_loop_keeps_counting_and_is_not_cancelled(self):
        cache: TTLCache[object] = TTLCache(_bounded())
        with _a_loop_running_in_another_thread() as foreign_loop:
            theirs = asyncio.run_coroutine_threadsafe(
                wedge_one_bypass(cache, 'their-key'), foreign_loop,
            ).result()
            mine = await wedge_one_bypass(cache, 'my-key')

            assert await reap_detached_refreshes() == 1
            assert mine.cancelled.is_set()
            assert not theirs.cancelled.is_set(), (
                'one app shutting down must not end a bypass another live app is running'
            )
            assert cache.key_state('their-key').live_bypasses == 1, (
                'it still holds a connection, so it still counts, and its own loop must '
                'still find it at its own shutdown'
            )
            await drain(*mine.callers)


# ── the registry (C3, δ2 half) ──────────────────────────────────────────

_CACHE_FIELDS: dict[str, CachePolicy] = {
    'scheduler': SCHEDULER_POLICY,
    'task_snapshot': TASK_SNAPSHOT_POLICY,
    'task_lookup': TASK_LOOKUP_POLICY,
    'escalation_corpus': ESCALATION_CORPUS_POLICY,
    'analytics': ANALYTICS_POLICY,
    'memory_evals': MEMORY_EVALS_POLICY,
    'lineage_failed_reads': LINEAGE_FAILED_READS_POLICY,
}
"""Each TTLCache field of the registry, and its production policy."""

_SERVED_FIELDS: dict[str, CachePolicy] = {
    'scheduler_state': SCHEDULER_STATE_POLICY,
    'prd_documents': PRD_DOCUMENTS_POLICY,
    'task_activity': TASK_ACTIVITY_POLICY,
    'lineage': LINEAGE_POLICY,
}
"""Each ServedRead field with a policy of its own, and that policy."""

_POLICY_BEARING = {**_CACHE_FIELDS, **_SERVED_FIELDS}


def _an_override() -> CachePolicy:
    """A policy no production constant equals: its clock is a FakeClock of its own."""
    return CachePolicy(ttl_seconds=7.0, clock=FakeClock())


def _policies(registry: CacheRegistry) -> Counter[CachePolicy]:
    return Counter(cache.policy for cache in registry.all())


class TestCacheRegistry:
    @pytest.mark.parametrize('name', sorted(_CACHE_FIELDS))
    def test_a_built_cache_field_carries_its_production_policy(self, name):
        cache = getattr(CacheRegistry.build(), name)
        assert isinstance(cache, TTLCache)
        assert cache.policy == _CACHE_FIELDS[name]

    def test_a_build_without_overrides_runs_every_cache_on_production(self):
        assert _policies(CacheRegistry.build()) == Counter(_POLICY_BEARING.values()), (
            'every TTLCache the registry built, those inside its ServedReads among them, '
            'carries its production policy'
        )

    @pytest.mark.parametrize('name', sorted(_POLICY_BEARING))
    def test_an_override_replaces_exactly_the_named_fields_policy(self, name):
        override = _an_override()
        registry = CacheRegistry.build({name: override})

        expected = Counter(_POLICY_BEARING.values())
        expected[_POLICY_BEARING[name]] -= 1
        expected[override] += 1
        assert _policies(registry) == +expected, (
            f'overriding {name!r} must change that one cache and leave the rest on production'
        )
        if name in _CACHE_FIELDS:
            assert getattr(registry, name).policy is override

    @pytest.mark.parametrize('name', ['no_such_cache', 'served_corpus'])
    def test_an_override_naming_no_policy_bearing_field_is_refused(self, name):
        with pytest.raises(ValueError) as raised:
            CacheRegistry.build({name: _an_override()})
        message = str(raised.value)
        assert repr(name) in message, f'the refusal must name the offending key: {message!r}'
        missing = [accepted for accepted in _POLICY_BEARING if accepted not in message]
        assert missing == [], f'the refusal must name every accepted name; missing {missing}'

    def test_the_registry_is_frozen(self):
        registry = CacheRegistry.build()
        pytest.raises(
            dataclasses.FrozenInstanceError,
            setattr, registry, 'task_snapshot', TTLCache(TASK_SNAPSHOT_POLICY),
        )

    def test_all_lists_each_cache_once(self):
        built = CacheRegistry.build().all()
        assert len(built) == len(_POLICY_BEARING)
        assert len({id(cache) for cache in built}) == len(built)

    @pytest.mark.parametrize('name', sorted(_SERVED_FIELDS))
    async def test_a_served_fields_own_cache_is_among_all(self, name):
        override = _an_override()
        registry = CacheRegistry.build({name: override})
        as_of = datetime(2026, 12, 22, tzinfo=UTC)

        async def read() -> Datum[int]:
            return Datum(1, as_of, DatumState.FRESH, None, 30)

        await getattr(registry, name).serve('k', read, now=as_of, freshness_bound_seconds=30)

        (inner,) = [cache for cache in registry.all() if cache.policy is override]
        assert inner.key_state('k').phase is SlotPhase.FRESH, (
            f'the cache all() lists for {name!r} is the one its ServedRead serves through'
        )

    def test_two_builds_share_no_cache(self):
        first, second = CacheRegistry.build(), CacheRegistry.build()
        assert not {id(cache) for cache in first.all()} & {id(cache) for cache in second.all()}
        assert first.served_corpus is not second.served_corpus

    def test_the_installed_registry_is_the_one_caches_answers(self):
        registry = CacheRegistry.build()
        install_caches(registry)
        assert caches() is registry
        replacement = CacheRegistry.build()
        install_caches(replacement)
        assert caches() is replacement

    def test_before_any_install_caches_raises_naming_install_caches(self):
        sources = [
            Path(ttl_cache_module.__file__).resolve().parents[2],
            Path(shared.__file__).resolve().parents[1],
        ]
        inherited = os.environ.get('PYTHONPATH')
        environ = {
            **os.environ,
            'PYTHONPATH': os.pathsep.join(
                [str(source) for source in sources] + ([inherited] if inherited else []),
            ),
        }
        ran = run_on_own_time(
            [sys.executable, '-c', 'from dashboard.data.ttl_cache import caches; caches()'],
            budget=_PROBE_OWN_TIME_BUDGET_SECS, env=environ,
        )
        assert ran.returncode == 1, ran.stderr
        assert 'LookupError' in ran.stderr, ran.stderr
        assert 'install_caches' in ran.stderr, ran.stderr


class TestProductionPolicies:
    def test_each_production_ttl_is_the_decided_value(self):
        assert {name: policy.ttl_seconds for name, policy in _POLICY_BEARING.items()} == {
            'scheduler': 5.0,
            'scheduler_state': 5.0,
            'task_snapshot': 15.0,
            'task_lookup': 600.0,
            'escalation_corpus': 60.0,
            'analytics': 60.0,
            'memory_evals': 60.0,
            'prd_documents': 30.0,
            'task_activity': 60.0,
            'lineage': 300.0,
            'lineage_failed_reads': 30.0,
        }

    def test_only_the_lineage_policies_raise_the_lock_bound(self):
        bounds = {
            name: policy.lock_acquire_timeout_seconds for name, policy in _POLICY_BEARING.items()
        }
        assert bounds.pop('lineage') == 100.0
        assert bounds.pop('lineage_failed_reads') == 100.0
        assert set(bounds.values()) == {DEFAULT_LOCK_ACQUIRE_TIMEOUT_SECONDS}
        assert LINEAGE_POLICY.lock_acquire_timeout_seconds > DEFAULT_LOCK_ACQUIRE_TIMEOUT_SECONDS
        assert (
            LINEAGE_FAILED_READS_POLICY.lock_acquire_timeout_seconds
            > DEFAULT_LOCK_ACQUIRE_TIMEOUT_SECONDS
        )

    def test_every_production_policy_measures_time_on_the_monotonic_clock(self):
        assert {policy.clock for policy in _POLICY_BEARING.values()} == {time.monotonic}
