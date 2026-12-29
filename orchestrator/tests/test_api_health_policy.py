"""ApiHealthPolicy: the one home of PRD C4's open-state consumer rules (task 3327).

Driven over a REAL ApiHealthGate on injected clocks, with a mutable config
provider standing in for a hot-reloaded ``api_health:`` block.  Contract:
plans/server-side-api-error-handling-prd.md C4, decisions 10 and 12.
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Callable
from datetime import UTC, datetime, timedelta

import pytest
from _orch_helpers import wait_responsive
from escalation.models import Escalation
from shared.api_health import ApiHealthGate, ApiHealthReporter, Closed, Open, Probing
from shared.invocation_outcome import OK, ServerError

from orchestrator.api_health_config import ApiHealthConfig
from orchestrator.api_health_policy import (
    STEWARD_DEFERRAL_RECHECK_SECS,
    ApiHealthPolicy,
    ProviderOutage,
    RecheckWait,
    is_api_attributed,
    wait_for_report,
)
from orchestrator.requeue_cause import RequeueCause

_WALL = datetime(2026, 12, 17, 12, 0, 0, tzinfo=UTC)


class _FakeMonotonic:
    def __init__(self) -> None:
        self.now = 1000.0

    def __call__(self) -> float:
        return self.now


class _FakeWall:
    def __init__(self) -> None:
        self.now = _WALL

    def __call__(self) -> datetime:
        return self.now

    def advance(self, *, hours: float) -> None:
        self.now += timedelta(hours=hours)


class _Config:
    """A config provider whose value the test swaps, as a hot reload would."""

    def __init__(self, **leaves: object) -> None:
        self.value = ApiHealthConfig.model_validate(leaves)

    def set(self, **leaves: object) -> None:
        self.value = self.value.model_copy(update=leaves)

    def __call__(self) -> ApiHealthConfig:
        return self.value


class _VirtualRecheck:
    """The policy's recheck wait on a virtual clock: a wait ends only when the test elapses it.

    Records each timeout it is handed.  It ignores the report event, so it
    stands in only where no report arrives.
    """

    def __init__(self) -> None:
        self.timeouts: list[float] = []
        self._elapsed = asyncio.Event()

    async def __call__(self, reported: asyncio.Event, timeout: float) -> None:
        self.timeouts.append(timeout)
        await self._elapsed.wait()
        self._elapsed = asyncio.Event()

    def elapse(self) -> None:
        """End the wait in progress, as its timeout passing would."""
        self._elapsed.set()


def _policy(
    *,
    recheck_wait: RecheckWait = wait_for_report,
    general_run_slots: int | None = 3,
    on_report: Callable[[ProviderOutage | None], None] | None = None,
    **leaves: object,
) -> tuple[ApiHealthPolicy, ApiHealthGate, _Config, _FakeWall]:
    """A policy over a real gate; ``general_run_slots`` is the pool attached to it, None for none.

    ``on_report`` is the outage observer handed to the policy; None keeps the policy's default.
    """
    wall = _FakeWall()
    gate = ApiHealthGate(monotonic_clock=_FakeMonotonic(), wall_clock=wall)
    config = _Config(**leaves)
    observer = {} if on_report is None else {'on_report': on_report}
    policy = ApiHealthPolicy(gate, config, wall_clock=wall, recheck_wait=recheck_wait, **observer)
    if general_run_slots is not None:
        policy.attach_general_run_slots(general_run_slots)
    return policy, gate, config, wall


async def _storm(policy: ApiHealthPolicy, n: int = 8, *, status: int = 529) -> None:
    for i in range(n):
        await policy.report(
            ServerError(status=status), task_id=f't{i % 3}', account='max-a', role='implementer'
        )


async def _ok(policy: ApiHealthPolicy, n: int = 1) -> None:
    for _ in range(n):
        await policy.report(OK(), task_id='t9', account='max-a', role='implementer')


def _l1(*, category: str = 'retry_cap_exhausted', cause: str | None) -> Escalation:
    return Escalation(
        id=f'esc-{category}-{cause}',
        task_id='42',
        agent_role='scheduler',
        severity='blocking',
        category=category,
        summary='an L1',
        level=1,
        retry_cap_trip=(
            None
            if cause is None
            else {'requeue_cause': cause, 'cap': 3, 'requeue_count': 3}
        ),
    )


class TestReportFeedsTheGate:
    def test_policy_is_an_api_health_reporter(self) -> None:
        policy, _gate, _config, _wall = _policy()
        assert isinstance(policy, ApiHealthReporter)

    def test_policy_exposes_its_gate(self) -> None:
        policy, gate, _config, _wall = _policy()
        assert policy.gate is gate

    @pytest.mark.asyncio
    async def test_throttle_follows_the_gate_through_trip_probe_and_close(self) -> None:
        policy, gate, _config, _wall = _policy()
        assert policy.throttles_dispatch() is False

        await _storm(policy)
        assert isinstance(gate.state(), Open)
        assert policy.throttles_dispatch() is True

        await _ok(policy)
        assert isinstance(gate.state(), Probing)
        assert policy.throttles_dispatch() is True, 'Probing is still degraded'

        await _ok(policy)
        assert isinstance(gate.state(), Closed)
        assert policy.throttles_dispatch() is False

    @pytest.mark.asyncio
    async def test_report_applies_the_call_time_thresholds(self) -> None:
        """A hot-reloaded threshold reaches the LIVE gate (the 'reloadable in name only' trap)."""
        policy, gate, config, _wall = _policy()
        await _storm(policy, 4)
        assert isinstance(gate.state(), Closed), '4 < the default min_failures of 8'

        config.set(min_failures=4)
        await _storm(policy, 1)

        assert gate.min_failures == 4
        assert isinstance(gate.state(), Open)

    @pytest.mark.asyncio
    async def test_an_unretunable_config_still_reports(self) -> None:
        """A config the gate refuses keeps the old thresholds; the outcome still counts."""
        policy, gate, config, _wall = _policy()
        config.value = ApiHealthConfig.model_construct(
            **{**config.value.model_dump(), 'min_failures': 0}
        )
        await _storm(policy)
        assert gate.min_failures == 8
        assert isinstance(gate.state(), Open)


@pytest.mark.asyncio
class TestDisabled:
    async def test_report_is_a_no_op(self) -> None:
        policy, gate, _config, _wall = _policy(enabled=False)
        await _storm(policy, 20)
        assert isinstance(gate.state(), Closed)
        assert gate.seconds_since_last_report() is None

    async def test_every_effect_is_off_even_on_an_open_gate(self) -> None:
        policy, gate, config, _wall = _policy()
        await _storm(policy)
        assert gate.is_degraded

        config.set(enabled=False)

        assert policy.throttles_dispatch() is False
        assert policy.suppresses_steward(529) is False
        assert policy.defers_watcher_rotation([_l1(cause=RequeueCause.PROVIDER_SERVER_ERROR)]) is False


@pytest.mark.asyncio
class TestStewardSuppression:
    @pytest.mark.parametrize('status', [500, 502, 503, 529])
    async def test_a_5xx_block_is_suppressed_while_degraded(self, status: int) -> None:
        policy, _gate, _config, _wall = _policy()
        await _storm(policy)
        assert policy.suppresses_steward(status) is True

    @pytest.mark.parametrize('status', [None, 429, 403, 401, 0])
    async def test_a_non_5xx_block_is_never_suppressed(self, status: int | None) -> None:
        policy, _gate, _config, _wall = _policy()
        await _storm(policy)
        assert policy.suppresses_steward(status) is False

    async def test_a_closed_gate_suppresses_nothing(self) -> None:
        policy, _gate, _config, _wall = _policy()
        assert policy.suppresses_steward(529) is False
        await _storm(policy)
        await _ok(policy, 2)
        assert policy.suppresses_steward(529) is False

    async def test_suppression_ends_at_the_escape(self) -> None:
        """Decision 12 / INV-4: suppression is bounded by max_open_before_l2_hours."""
        policy, _gate, _config, wall = _policy(max_open_before_l2_hours=2.0)
        await _storm(policy)

        wall.advance(hours=1.99)
        assert policy.suppresses_steward(529) is True
        wall.advance(hours=0.01)
        assert policy.suppresses_steward(529) is False

    async def test_the_escape_counts_from_the_original_trip_across_probes(self) -> None:
        policy, _gate, _config, wall = _policy(max_open_before_l2_hours=2.0)
        await _storm(policy)
        wall.advance(hours=1.5)
        await _ok(policy)  # Probing; since is carried over
        wall.advance(hours=0.6)
        assert policy.suppresses_steward(529) is False

    async def test_the_escape_reads_the_call_time_config(self) -> None:
        policy, _gate, config, wall = _policy(max_open_before_l2_hours=2.0)
        await _storm(policy)
        wall.advance(hours=1.0)
        assert policy.suppresses_steward(529) is True
        config.set(max_open_before_l2_hours=0.5)
        assert policy.suppresses_steward(529) is False


async def _yield(times: int = 20) -> None:
    for _ in range(times):
        await asyncio.sleep(0)


def _wait(policy: ApiHealthPolicy, task_id: str) -> asyncio.Task[bool]:
    """A 529 block for *task_id* waiting out the outage, as a task."""
    return asyncio.create_task(policy.wait_until_steward_allowed(529, task_id=task_id))


async def _returns_at_once(waiter: asyncio.Task[bool]) -> bool:
    """*waiter*'s result, which must arrive with no report and no recheck."""
    await _yield()
    if not waiter.done():
        await _cancel(waiter)
        pytest.fail('the wait did not return at once')
    return waiter.result()


async def _cancel(*waiters: asyncio.Task[object]) -> None:
    for waiter in waiters:
        waiter.cancel()
    await asyncio.gather(*waiters, return_exceptions=True)


@pytest.mark.asyncio
class TestWaitUntilStewardAllowed:
    async def test_returns_when_two_probes_close_the_gate(self) -> None:
        policy, _gate, _config, _wall = _policy()
        await _storm(policy)

        waiter = asyncio.create_task(policy.wait_until_steward_allowed(529, task_id='p'))
        await _yield()
        assert not waiter.done(), 'the gate is still degraded'

        await _ok(policy)
        await _yield()
        assert not waiter.done(), 'Probing is still degraded'

        await _ok(policy)
        await wait_responsive(waiter, label='two probes close the gate and release the steward')

    async def test_stays_pending_while_the_gate_stays_degraded(self) -> None:
        policy, _gate, _config, _wall = _policy()
        await _storm(policy)

        waiter = asyncio.create_task(policy.wait_until_steward_allowed(529, task_id='p'))
        await _yield()
        await _storm(policy, 3)  # more 5xx reports wake the waiter, which re-checks
        await _yield()
        try:
            assert not waiter.done()
        finally:
            waiter.cancel()
            with pytest.raises(asyncio.CancelledError):
                await waiter

    async def test_returns_immediately_once_the_escape_is_reached(self) -> None:
        policy, _gate, _config, wall = _policy(max_open_before_l2_hours=2.0)
        await _storm(policy)
        wall.advance(hours=3)
        await wait_responsive(
            policy.wait_until_steward_allowed(529, task_id='p'),
            label='the escape releases the steward at once',
        )

    async def test_returns_immediately_for_a_non_5xx_block(self) -> None:
        policy, _gate, _config, _wall = _policy()
        await _storm(policy)
        await wait_responsive(
            policy.wait_until_steward_allowed(None, task_id='p'),
            label='a non-5xx block releases the steward at once',
        )

    async def test_a_disable_with_no_traffic_is_seen_at_the_next_recheck(self) -> None:
        recheck = _VirtualRecheck()
        policy, _gate, config, _wall = _policy(recheck_wait=recheck)
        await _storm(policy)

        waiter = _wait(policy, 'p')
        try:
            await _yield()
            assert recheck.timeouts == [STEWARD_DEFERRAL_RECHECK_SECS]
            config.set(enabled=False)
            await _yield()
            assert not waiter.done(), 'with no report, only the recheck re-reads the config'

            recheck.elapse()
            assert await wait_responsive(waiter, label='the recheck sees the disable') is True
        finally:
            await _cancel(waiter)
        assert recheck.timeouts == [STEWARD_DEFERRAL_RECHECK_SECS]

    async def test_the_recheck_never_sleeps_past_the_escape(self) -> None:
        recheck = _VirtualRecheck()
        policy, _gate, _config, wall = _policy(recheck_wait=recheck, max_open_before_l2_hours=2.0)
        await _storm(policy)
        wall.advance(hours=2.0 - 30 / 3600)

        waiter = _wait(policy, 'p')
        try:
            await _yield()
            assert recheck.timeouts == [pytest.approx(30.0)]

            wall.advance(hours=1)
            recheck.elapse()
            assert await wait_responsive(waiter, label='the recheck at the escape releases the steward') is True
        finally:
            await _cancel(waiter)
        assert len(recheck.timeouts) == 1


@pytest.mark.asyncio
class TestWaitForReport:
    """The real recheck wait: whichever comes first of a report and the timeout."""

    async def test_returns_when_the_report_arrives(self) -> None:
        reported = asyncio.Event()
        waiter = asyncio.create_task(wait_for_report(reported, STEWARD_DEFERRAL_RECHECK_SECS))
        try:
            await _yield()
            assert not waiter.done()
            reported.set()
            await wait_responsive(waiter, label='a report ends the wait')
        finally:
            await _cancel(waiter)

    @pytest.mark.timing(reason='steward-deferral recheck bound')
    async def test_returns_when_the_timeout_passes_with_no_report(self) -> None:
        await wait_responsive(
            wait_for_report(asyncio.Event(), 0.01), label='the timeout ends a wait with no report',
        )


@pytest.mark.asyncio
class TestDeferralRegistry:
    """Who is deferring, so the scheduler stops counting them as the probe (review:3327:b37395cf787b)."""

    async def test_a_deferring_task_is_listed_until_the_gate_closes(self) -> None:
        policy, _gate, _config, _wall = _policy()
        await _storm(policy)
        assert policy.deferring_task_ids() == frozenset()

        waiter = _wait(policy, 'p')
        try:
            await _yield()
            assert policy.deferring_task_ids() == frozenset({'p'})
            await _ok(policy, 2)
            assert await wait_responsive(waiter, label='two OKs end the deferral') is True
        finally:
            await _cancel(waiter)
        assert policy.deferring_task_ids() == frozenset()

    async def test_a_cancelled_waiter_is_no_longer_listed(self) -> None:
        policy, _gate, _config, _wall = _policy()
        await _storm(policy)
        waiter = _wait(policy, 'p')
        await _yield()
        assert policy.deferring_task_ids() == frozenset({'p'})

        await _cancel(waiter)

        assert waiter.cancelled()
        assert policy.deferring_task_ids() == frozenset()


@pytest.mark.asyncio
class TestDeferralBound:
    """A deferral holds its run slot, so at most one fewer than the attached pool's slots defer at once."""

    async def test_the_last_run_slot_is_never_held_by_a_deferral(self) -> None:
        policy, _gate, _config, _wall = _policy()
        await _storm(policy)
        a, b = _wait(policy, 'a'), _wait(policy, 'b')
        try:
            await _yield()
            assert not a.done() and not b.done()

            assert await _returns_at_once(_wait(policy, 'c')) is False
            assert policy.deferring_task_ids() == frozenset({'a', 'b'})
            assert policy.gate.is_degraded
        finally:
            await _cancel(a, b)

    async def test_a_single_run_slot_defers_nothing(self) -> None:
        policy, _gate, _config, _wall = _policy(general_run_slots=1)
        await _storm(policy)
        assert await _returns_at_once(_wait(policy, 'a')) is False
        assert policy.deferring_task_ids() == frozenset()

    async def test_no_attached_pool_defers_nothing(self) -> None:
        policy, _gate, _config, _wall = _policy(general_run_slots=None)
        await _storm(policy)
        assert await _returns_at_once(_wait(policy, 'a')) is False
        assert policy.deferring_task_ids() == frozenset()

    async def test_the_latest_attached_pool_sets_the_bound(self) -> None:
        policy, _gate, _config, _wall = _policy(general_run_slots=1)
        await _storm(policy)
        policy.attach_general_run_slots(2)
        a = _wait(policy, 'a')
        try:
            await _yield()
            assert policy.deferring_task_ids() == frozenset({'a'})
        finally:
            await _cancel(a)

    async def test_a_freed_place_admits_the_next_deferral(self) -> None:
        policy, _gate, _config, _wall = _policy(general_run_slots=2)
        await _storm(policy)
        a = _wait(policy, 'a')
        try:
            await _yield()
            assert not a.done()
            assert await _returns_at_once(_wait(policy, 'b')) is False

            await _cancel(a)
            b = _wait(policy, 'b')
            try:
                await _yield()
                assert not b.done()
                assert policy.deferring_task_ids() == frozenset({'b'})
            finally:
                await _cancel(b)
        finally:
            await _cancel(a)


def test_a_negative_run_slot_pool_is_refused() -> None:
    policy, _gate, _config, _wall = _policy(general_run_slots=None)
    with pytest.raises(ValueError, match='general run slots'):
        policy.attach_general_run_slots(-1)


@pytest.mark.asyncio
class TestNothingToDefer:
    """A block the policy does not suppress returns at once and is never listed."""

    @pytest.mark.parametrize('status', [None, 429])
    async def test_a_non_5xx_block(self, status: int | None) -> None:
        policy, _gate, _config, _wall = _policy()
        await _storm(policy)
        waiter = asyncio.create_task(
            policy.wait_until_steward_allowed(status, task_id='p'),
        )
        assert await _returns_at_once(waiter) is False
        assert policy.deferring_task_ids() == frozenset()

    async def test_a_closed_gate(self) -> None:
        policy, _gate, _config, _wall = _policy()
        assert await _returns_at_once(_wait(policy, 'p')) is False
        assert policy.deferring_task_ids() == frozenset()

    async def test_a_disabled_policy(self) -> None:
        policy, _gate, config, _wall = _policy()
        await _storm(policy)
        config.set(enabled=False)
        assert await _returns_at_once(_wait(policy, 'p')) is False
        assert policy.deferring_task_ids() == frozenset()

    async def test_the_escape_already_reached(self) -> None:
        policy, _gate, _config, wall = _policy(max_open_before_l2_hours=2.0)
        await _storm(policy)
        wall.advance(hours=3)
        assert await _returns_at_once(_wait(policy, 'p')) is False
        assert policy.deferring_task_ids() == frozenset()


class _RecordingObserver:
    """An outage observer that keeps every value the policy hands it, in order."""

    def __init__(self) -> None:
        self.seen: list[ProviderOutage | None] = []

    def __call__(self, outage: ProviderOutage | None) -> None:
        self.seen.append(outage)

    @property
    def last(self) -> ProviderOutage | None:
        return self.seen[-1]


def _observed_policy(**leaves: object) -> tuple[ApiHealthPolicy, ApiHealthGate, _Config, _FakeWall, _RecordingObserver]:
    observer = _RecordingObserver()
    policy, gate, config, wall = _policy(on_report=observer)
    config.set(**leaves)
    return policy, gate, config, wall, observer


@pytest.mark.asyncio
class TestOutageObserver:
    """Every report hands the injected observer the policy's outage, or None (task 3328)."""

    async def test_a_closed_gate_hands_none_once_per_report(self) -> None:
        policy, gate, _config, _wall, observer = _observed_policy()
        await _storm(policy, 1)
        await _ok(policy)
        assert isinstance(gate.state(), Closed)
        assert observer.seen == [None, None]

    async def test_the_trip_hands_the_outage_on_the_escape_clock(self) -> None:
        policy, gate, _config, _wall, observer = _observed_policy(max_open_before_l2_hours=2.0)
        await _storm(policy)

        state = gate.state()
        assert isinstance(state, Open)
        assert len(observer.seen) == 8
        assert observer.seen[:7] == [None] * 7, 'the gate tripped on the eighth 5xx'
        assert observer.last == ProviderOutage(
            since=state.since,
            stats=state.stats,
            escape_at=state.since + timedelta(hours=2.0),
            escape_reached=False,
        )

    async def test_a_5xx_past_the_escape_hands_escape_reached(self) -> None:
        policy, _gate, _config, wall, observer = _observed_policy(max_open_before_l2_hours=2.0)
        await _storm(policy)
        wall.advance(hours=2.5)
        await _storm(policy, 1)
        assert observer.last is not None
        assert observer.last.escape_reached is True

    async def test_a_probing_ok_past_the_escape_hands_escape_reached(self) -> None:
        policy, gate, _config, wall, observer = _observed_policy(max_open_before_l2_hours=2.0)
        await _storm(policy)
        wall.advance(hours=2.5)
        await _ok(policy)
        assert isinstance(gate.state(), Probing)
        assert observer.last is not None
        assert observer.last.escape_reached is True

    async def test_a_reloaded_longer_bound_turns_the_escape_back_off(self) -> None:
        policy, _gate, config, wall, observer = _observed_policy(max_open_before_l2_hours=2.0)
        await _storm(policy)
        wall.advance(hours=2.5)
        await _storm(policy, 1)
        assert observer.last is not None and observer.last.escape_reached is True

        config.set(max_open_before_l2_hours=4.0)
        await _storm(policy, 1)

        assert observer.last is not None
        assert observer.last.escape_reached is False
        assert observer.last.escape_at == observer.last.since + timedelta(hours=4.0)

    async def test_the_two_oks_that_close_the_gate_end_with_none(self) -> None:
        policy, gate, _config, _wall, observer = _observed_policy()
        await _storm(policy)
        await _ok(policy)
        assert isinstance(observer.last, ProviderOutage), 'Probing is still an outage'
        await _ok(policy)
        assert isinstance(gate.state(), Closed)
        assert observer.last is None

    async def test_a_disabled_breaker_hands_none_mid_outage(self) -> None:
        policy, gate, config, _wall, observer = _observed_policy()
        await _storm(policy)
        assert gate.is_degraded
        config.set(enabled=False)

        returned = await policy.report(ServerError(status=529), task_id='t0', account='max-a', role='implementer')

        assert returned is None
        assert len(observer.seen) == 9
        assert observer.last is None

    async def test_a_raising_observer_does_not_break_the_report(self, caplog: pytest.LogCaptureFixture) -> None:
        def explode(_outage: ProviderOutage | None) -> None:
            raise RuntimeError('escalation queue unavailable')

        policy, gate, _config, _wall = _policy(on_report=explode)
        with caplog.at_level(logging.WARNING, logger='orchestrator.api_health_policy'):
            await _storm(policy, 7)
            returned = await policy.report(
                ServerError(status=529), task_id='t1', account='max-a', role='implementer'
            )

        assert isinstance(returned, Open)
        assert returned == gate.state()
        warnings = [
            r for r in caplog.records
            if r.name == 'orchestrator.api_health_policy' and r.levelno == logging.WARNING
        ]
        assert warnings and all('observer' in r.getMessage() for r in warnings)
        assert all(r.exc_info is not None for r in warnings)


class TestWatcherRotationDeferral:
    def test_api_attribution_reads_the_structured_cause(self) -> None:
        assert is_api_attributed(_l1(cause=RequeueCause.PROVIDER_SERVER_ERROR)) is True
        assert is_api_attributed(_l1(cause=RequeueCause.REVIEWER_TRANSIENT)) is False
        assert is_api_attributed(_l1(category='design_concern', cause=None)) is False

    def test_the_outages_own_api_degraded_record_is_api_attributed(self) -> None:
        """The narrative record carries no retry_cap_trip; its category alone attributes it."""
        record = _l1(category='api_degraded', cause=None)
        assert record.level == 1 and record.retry_cap_trip is None
        assert is_api_attributed(record) is True

    @pytest.mark.asyncio
    async def test_a_lone_api_degraded_l1_defers_the_rotation_until_the_gate_closes(self) -> None:
        policy, _gate, _config, _wall = _policy()
        await _storm(policy)
        record = _l1(category='api_degraded', cause=None)
        assert policy.defers_watcher_rotation([record]) is True

        await _ok(policy, 2)

        assert policy.defers_watcher_rotation([record]) is False

    @pytest.mark.asyncio
    async def test_deferred_while_degraded_and_every_l1_is_api_attributed(self) -> None:
        policy, _gate, _config, _wall = _policy()
        await _storm(policy)
        l1s = [
            _l1(cause=RequeueCause.PROVIDER_SERVER_ERROR),
            _l1(cause=RequeueCause.PROVIDER_SERVER_ERROR),
        ]
        assert policy.defers_watcher_rotation(l1s) is True

    @pytest.mark.asyncio
    async def test_a_non_api_l1_lets_the_rotation_run(self) -> None:
        policy, _gate, _config, _wall = _policy()
        await _storm(policy)
        l1s = [
            _l1(cause=RequeueCause.PROVIDER_SERVER_ERROR),
            _l1(category='design_concern', cause=None),
        ]
        assert policy.defers_watcher_rotation(l1s) is False

    @pytest.mark.asyncio
    async def test_a_closed_gate_never_defers(self) -> None:
        policy, _gate, _config, _wall = _policy()
        assert policy.defers_watcher_rotation(
            [_l1(cause=RequeueCause.PROVIDER_SERVER_ERROR)]
        ) is False

    @pytest.mark.asyncio
    async def test_no_actionable_l1s_is_nothing_to_defer(self) -> None:
        policy, _gate, _config, _wall = _policy()
        await _storm(policy)
        assert policy.defers_watcher_rotation([]) is False
