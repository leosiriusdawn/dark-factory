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
import logging
from collections.abc import Callable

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


# ── bounded waits and the bypass ─────────────────────────────────────────

_BOUND = 0.05
_CACHE_LOGGER = 'dashboard.data.ttl_cache'


def _bounded(**overrides: object) -> CachePolicy:
    """A policy with a short lock bound, for a test on the virtual clock."""
    fields: dict[str, object] = {
        'ttl_seconds': 60.0, 'lock_acquire_timeout_seconds': _BOUND, 'rewarn_every': 3,
    }
    fields.update(overrides)
    return CachePolicy(**fields)  # type: ignore[arg-type]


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


class TestLiveBypassCap:
    @pytest.mark.timing(
        reason='awaited only from virtual_clock_test bodies: its sleeps advance the '
        'virtual clock across the bypass bound under test',
    )
    async def _to_the_cap(
        self, cache: TTLCache[object], refresh: _PerCall, *, callers: int, key: str = 'k',
        cache_ok: Callable[[object], bool] | None = None, cap: int = 2,
    ) -> list[asyncio.Task[object]]:
        """A holder, then *callers* more arriving every 0.6 bound-windows, all wedging."""
        kwargs = {} if cache_ok is None else {'cache_ok': cache_ok}
        started = [asyncio.create_task(cache.get_or_refresh(key, refresh, **kwargs))]
        await asyncio.sleep(0)
        live_seen = []
        for _ in range(callers):
            started.append(asyncio.create_task(cache.get_or_refresh(key, refresh, **kwargs)))
            await asyncio.sleep(_BOUND * 0.6)
            live_seen.append(cache.key_state(key).live_bypasses)
        await asyncio.sleep(_BOUND * 3)
        live_seen.append(cache.key_state(key).live_bypasses)
        assert max(live_seen) <= cap, f'live bypasses exceeded the cap of {cap}: {live_seen}'
        return started

    @virtual_clock_test
    async def test_live_bypasses_never_exceed_the_cap_across_many_windows(self, caplog):
        cache: TTLCache[object] = TTLCache(_bounded(max_live_bypasses_per_key=2))
        refresh = _PerCall()
        caplog.set_level(logging.DEBUG, logger=_CACHE_LOGGER)
        callers = await self._to_the_cap(cache, refresh, callers=20)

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
        callers = await self._to_the_cap(cache, refresh, callers=6)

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
        callers = await self._to_the_cap(cache, refresh, callers=6, key='a')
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
        callers = await self._to_the_cap(cache, refresh, callers=6, cache_ok=_never)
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
        ttl = [60.0]
        cache: TTLCache[object] = TTLCache(_bounded(ttl_seconds=lambda: ttl[0]))
        await cache.get_or_refresh('ancient', _Counted())
        holder = await _hold(cache, 'k')
        ttl[0] = 0.0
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
        from dashboard.data.ttl_cache import reap_detached_refreshes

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
