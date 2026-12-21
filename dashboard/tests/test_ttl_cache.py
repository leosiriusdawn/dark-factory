"""Tests for dashboard.data.ttl_cache: the dashboard's single-flight TTL cache.

Driven only through the module's public seams: CachePolicy, TTLCache's
get_fresh / get_or_refresh / key_state / clear / cancel_live_bypasses, and
reap_detached_refreshes. key_state is the observation seam, so no test reads
a private attribute of the cache or of an asyncio object. A test that needs a
short lock bound or rewarn interval builds a CachePolicy with it.
"""

from __future__ import annotations

import asyncio
import dataclasses

import pytest
from shared.testing_virtual_clock import virtual_clock_test

from dashboard.data.ttl_cache import (
    DEFAULT_LOCK_ACQUIRE_TIMEOUT_SECONDS,
    DEFAULT_REWARN_EVERY,
    CachePolicy,
    KeyState,
    SlotPhase,
    TTLCache,
)

pytestmark = pytest.mark.medium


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
        kwargs: dict[str, object] = {'ttl_seconds': 60.0, field: value}
        with pytest.raises(ValueError) as raised:
            CachePolicy(**kwargs)  # type: ignore[arg-type]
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

    def test_a_policy_is_frozen(self):
        policy = CachePolicy(ttl_seconds=60.0)
        with pytest.raises(dataclasses.FrozenInstanceError):
            policy.ttl_seconds = 1.0  # type: ignore[misc]

    def test_a_callable_ttl_is_accepted_unvalidated_even_at_zero(self):
        calls: list[None] = []

        def zero() -> float:
            calls.append(None)
            return 0.0

        policy = CachePolicy(ttl_seconds=zero)
        assert calls == [], 'a callable TTL must not be called at construction'
        assert policy.resolve_ttl() == 0.0
        assert CachePolicy(ttl_seconds=12.5).resolve_ttl() == 12.5

    def test_a_cache_refuses_anything_but_a_policy(self):
        with pytest.raises(TypeError, match='float'):
            TTLCache(60.0)  # type: ignore[arg-type]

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

    async def test_a_callable_ttl_is_resolved_at_each_check(self):
        ttl = [60.0]
        cache: TTLCache[object] = TTLCache(CachePolicy(ttl_seconds=lambda: ttl[0]))
        refresh = _Counted()

        await cache.get_or_refresh('k', refresh)
        assert cache.key_state('k').phase is SlotPhase.FRESH

        ttl[0] = 0.0
        assert cache.key_state('k').phase is SlotPhase.STALE
        assert cache.get_fresh('k') is None
        await cache.get_or_refresh('k', refresh)
        assert refresh.calls == 2, 'a TTL lowered to 0.0 must force the next call to refresh'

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
    async def test_key_space_is_bounded_by_disuse(self, n_keys):
        ttl = [60.0]
        cache: TTLCache[object] = TTLCache(CachePolicy(ttl_seconds=lambda: ttl[0]))
        refresh = _Counted()
        for i in range(n_keys):
            await cache.get_or_refresh(f'root|o={i}', refresh)

        ttl[0] = 0.0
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

    async def test_a_sweep_never_reclaims_a_slot_a_caller_still_needs(self):
        """The released-but-not-yet-resumed window: the lock reads free while a waiter is woken.

        This test's own coroutine is the lock holder, so the code after its
        ``get_or_refresh`` returns runs before the woken waiter resumes. The
        cold miss on 'other' never yields, so its sweep runs in that window too.
        """
        ttl = [60.0]
        cache: TTLCache[object] = TTLCache(CachePolicy(ttl_seconds=lambda: ttl[0]))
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

        ttl[0] = 0.0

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
