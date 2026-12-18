"""The shadow coordinator's storm escape (plans/live-shadow-eval-prd.md decision 10, INV-4).

Drives the coordinator's escape (row 11) on real stores: a tripped guard
pauses durably, files exactly one escalation, survives a restart, and a resume
restarts every window. The pure storm policy is pinned in
test_shadow_storm_policy.py.
"""

from __future__ import annotations

import asyncio
import functools
import logging
import sqlite3
import threading
from datetime import timedelta

import pytest
import pytest_asyncio
from _orch_helpers import wait_responsive
from _shadow_all_in_seed import RULES, SHEET
from _shadow_budget_seed import RoleSpend, write_roles_result
from _shadow_coordinator_doubles import (
    INCUMBENTS,
    PROJECT_ID,
    RUN_ID,
    START,
    CoordinatorRig,
    RecordingEscalator,
    build_coordinator,
    completed,
    make_task,
    restarted,
    shadow_config,
)
from shared.cost_store import CostStore

from orchestrator.evals import configs
from orchestrator.evals.price_sheet import PriceSheet
from orchestrator.evals.shadow_budget_pricing import NoPlanBasis, price_window
from orchestrator.event_store import EventType
from orchestrator.run_store import ShadowCell, ShadowCellQuery, ShadowStormRecord
from orchestrator.shadow_budget import BudgetPricer
from orchestrator.shadow_storm_policy import COST_UNREADABLE_PAUSE, StormState, StormTrip
from orchestrator.shadow_types import (
    CostBasis,
    PlanSource,
    ReferenceKind,
    ShadowCellState,
    ShadowShape,
    ShadowStormCause,
)
from orchestrator.workflow_types import WorkflowState

_S = ShadowCellState

_METERED_CANDIDATE = 'claude-sonnet-max'
_SUBSCRIPTION_CANDIDATE = 'glm-5.3-endpoint'
_STREAK_LENGTH = 5
_STREAK_TASKS = tuple(f'streak-{i}' for i in range(_STREAK_LENGTH))
_SEEDED_REASONS = {_S.FAILED: 'runner_raised:RuntimeError', _S.EXPIRED: 'settle_deadline'}


@pytest_asyncio.fixture
async def costs(tmp_path):
    async with CostStore(tmp_path / 'runs.db') as store:
        yield store


def _storm_rig(tmp_path, costs, **config) -> CoordinatorRig:
    return build_coordinator(tmp_path, costs, config=shadow_config(**config))


def _cells(rig: CoordinatorRig) -> list[ShadowCell]:
    return rig.store.find_shadow_cells(ShadowCellQuery(project_id=PROJECT_ID))


def _skip_reasons(rig: CoordinatorRig) -> list[str]:
    return [row['data']['reason'] for row in rig.events_of(EventType.shadow_cell_skipped)]


def _causes(rig: CoordinatorRig) -> list[ShadowStormCause]:
    return [trip.cause for trip in rig.escalator.trips]


_ESCALATION_ID = 'esc-shadow-eval-storm-dark_factory-1'

# A held store write's hang guard: the test always releases the hold in a
# `finally`, so this bound only stops a broken test from wedging its thread.
_HELD_WRITE_HANG_GUARD_S = 5.0
# How long a cancelled-resume test gives an evaluation to run while the lift is
# held. A correct coordinator parks the evaluation on the storm lock, so the
# window always elapses and the verdict never depends on it; it only gives a
# regressed coordinator (one that lets the evaluation through) time to show it.
_UNLOCKED_EVALUATION_WINDOW_S = 0.5


async def _resume(rig: CoordinatorRig) -> ShadowStormRecord | None:
    return await rig.coordinator.resume(lifted_by='interactive', escalation_id=_ESCALATION_ID)


def _fail_every_run(rig: CoordinatorRig) -> None:
    rig.runner.script(
        ShadowShape.IMPLEMENTER, _METERED_CANDIDATE, run_raises=RuntimeError('runner broke'),
    )


async def _open_and_finish(rig: CoordinatorRig, *task_ids: str) -> list[str]:
    opened: list[str] = []
    for task_id in task_ids:
        opened += await rig.coordinator.on_phase(
            make_task(task_id), WorkflowState.PLAN, entering=False,
        )
    await rig.coordinator.join()
    return opened


async def _tripped_streak(tmp_path, costs) -> CoordinatorRig:
    rig = _storm_rig(tmp_path, costs, failure_streak_pause=_STREAK_LENGTH)
    _fail_every_run(rig)
    opened = await _open_and_finish(rig, *_STREAK_TASKS)
    assert len(opened) == _STREAK_LENGTH
    return rig


def _seed(
    rig: CoordinatorRig,
    state: ShadowCellState,
    *,
    task_id: str,
    cost_usd: float = 0.0,
    reason: str | None = None,
) -> ShadowCell:
    """Store a cell already in *state*, opened now; the clock then moves on a minute."""
    now = rig.clock.now()
    cell = ShadowCell(
        cell_id=f'seed-{task_id}',
        project_id=PROJECT_ID,
        task_id=task_id,
        shape=ShadowShape.IMPLEMENTER,
        candidate=_METERED_CANDIDATE,
        incumbent=INCUMBENTS[ShadowShape.IMPLEMENTER],
        stratum=('df', 'feature', 'full'),
        base_sha='a' * 40,
        state=state,
        cost_basis=CostBasis.METERED,
        configured_model='sonnet',
        plan_source=PlanSource.PRODUCTION,
        reason=reason or _SEEDED_REASONS.get(state),
        reference_kind=ReferenceKind.NONE if state is _S.SETTLED else None,
        cost_usd=cost_usd,
        run_id=RUN_ID,
        opened_at=now,
        settle_deadline=now + timedelta(hours=168),
        settled_at=now if state.stamps_settled_at else None,
    )
    rig.store.insert_shadow_cell(cell)
    rig.clock.advance(timedelta(minutes=1))
    return cell


_NO_SHEET = NoPlanBasis('no eval price sheet at /nowhere/eval-price-sheet.yaml')


def _priced_on(sheet: PriceSheet | NoPlanBasis) -> BudgetPricer:
    return functools.partial(price_window, sheet=sheet, rules=RULES)


def _budget_rig(tmp_path, costs, candidate: str, pricer: BudgetPricer) -> CoordinatorRig:
    return build_coordinator(
        tmp_path, costs,
        config=shadow_config(candidates=[candidate], daily_budget_usd=1.0),
        budget_spend=pricer,
    )


_SEAT_ROLES: dict[str, RoleSpend] = {
    'implementer': ('sonnet', 0.3, 'cli'), 'reviewer': ('opus', 0.2, 'cli'),
    'judge': ('sonnet', 0.1, 'cli'),
}
"""0.6 list dollars, every role on the Claude seat: 0.072 on the fixture sheet."""

_GLM_ROLES: dict[str, RoleSpend] = {
    'implementer': (configs.GLM_MODEL, 0.2, 'price_table'),
    'debugger': (configs.GLM_MODEL, 0.1, 'price_table'),
    'reviewer': ('opus', 0.1, 'cli'), 'judge': ('sonnet', 0.1, 'cli'),
}
"""GLM implementer and debugger on the row's credits, an opus reviewer and the judge on the seat."""


def _runs_record(
    rig: CoordinatorRig, tmp_path, candidate: str, roles: dict[str, RoleSpend], **outcome,
) -> None:
    """Each *candidate* run completes, writing a real result under its own cell that records *roles*."""
    rig.runner.script(
        ShadowShape.IMPLEMENTER, candidate,
        outcome_for=lambda request: completed(
            result_path=write_roles_result(tmp_path / 'results', request.cell, roles), **outcome,
        ),
    )


async def _seed_production_cost(costs: CostStore, task_id: str, cost_usd: float) -> None:
    await costs.save_invocation(
        run_id='run-production', task_id=task_id, project_id=PROJECT_ID,
        account_name='max-a', model='opus', role='implementer',
        cost_usd=cost_usd, input_tokens=None, output_tokens=None,
        cache_read_tokens=None, cache_create_tokens=None, duration_ms=100, capped=False,
        started_at=START.isoformat(), completed_at=START.isoformat(),
    )


class TestFailureStreakEscape:
    @pytest.mark.asyncio
    async def test_a_streak_pauses_once_and_holds_every_later_open(self, tmp_path, costs):
        rig = await _tripped_streak(tmp_path, costs)

        assert {cell.state for cell in _cells(rig)} == {_S.FAILED}
        state = rig.coordinator.storm_state()
        assert (state.paused, state.cause) == (True, ShadowStormCause.FAILURE_STREAK)
        assert _causes(rig) == [ShadowStormCause.FAILURE_STREAK]
        detail = rig.escalator.trips[0].detail
        assert state.detail == detail
        assert all(cell.cell_id in detail for cell in _cells(rig))

        later = await rig.coordinator.on_phase(
            make_task('after-the-storm'), WorkflowState.PLAN, entering=False,
        )

        assert later == []
        assert _skip_reasons(rig) == ['paused']
        assert len(_cells(rig)) == _STREAK_LENGTH

    @pytest.mark.asyncio
    async def test_a_further_failure_while_paused_files_no_second_escalation(self, tmp_path, costs):
        rig = await _tripped_streak(tmp_path, costs)
        _seed(rig, _S.FAILED, task_id='sixth-failure')

        await rig.coordinator.expire(rig.clock.now())

        assert rig.coordinator.storm_state().paused is True
        assert len(rig.escalator.trips) == 1

    @pytest.mark.asyncio
    async def test_the_pause_survives_a_restart_without_a_second_escalation(self, tmp_path, costs):
        rig = await _tripped_streak(tmp_path, costs)
        after = restarted(rig, tmp_path, costs, run_id='run-after-restart')

        await after.coordinator.reconcile_on_start()

        state = after.coordinator.storm_state()
        assert (state.paused, state.cause) == (True, ShadowStormCause.FAILURE_STREAK)
        assert after.escalator.trips == []
        assert len(rig.escalator.trips) == 1
        assert await after.coordinator.on_phase(
            make_task('after-restart'), WorkflowState.PLAN, entering=False,
        ) == []

    @pytest.mark.asyncio
    async def test_resume_lifts_the_pause_and_restarts_the_streak(self, tmp_path, costs):
        rig = await _tripped_streak(tmp_path, costs)
        rig.clock.advance(timedelta(minutes=5))

        cleared = await _resume(rig)

        assert cleared is not None and cleared.cause is ShadowStormCause.FAILURE_STREAK

        assert rig.coordinator.storm_state() == StormState(paused=False, cause=None, detail=None)
        assert rig.store.get_shadow_storm(PROJECT_ID).paused is False

        opened = await _open_and_finish(rig, 'after-resume')
        await rig.coordinator.expire(rig.clock.now())

        assert [cell.state for cell in _cells(rig) if cell.cell_id in opened] == [_S.FAILED]
        assert rig.coordinator.storm_state().paused is False
        assert rig.store.get_shadow_storm(PROJECT_ID).paused is False
        assert len(rig.escalator.trips) == 1

    @pytest.mark.asyncio
    async def test_resume_returns_the_pause_it_cleared_and_records_the_lift(self, tmp_path, costs):
        rig = await _tripped_streak(tmp_path, costs)
        trip_detail = rig.escalator.trips[0].detail
        rig.clock.advance(timedelta(minutes=5))

        cleared = await _resume(rig)

        assert cleared is not None
        assert cleared.cause is ShadowStormCause.FAILURE_STREAK
        assert cleared.detail == trip_detail
        assert cleared.paused_at is not None
        row = rig.store.get_shadow_storm(PROJECT_ID)
        assert row.paused is False
        assert row.resumed_at is not None
        assert rig.coordinator.storm_state().paused is False
        [event] = rig.events_of(EventType.shadow_storm_resumed)
        assert event['data'] == {
            'lifted_by': 'interactive',
            'escalation_id': _ESCALATION_ID,
            'cause': ShadowStormCause.FAILURE_STREAK.value,
            'detail': trip_detail,
            'paused_at': cleared.paused_at.isoformat(),
            'resumed_at': row.resumed_at.isoformat(),
        }

    @pytest.mark.asyncio
    async def test_resume_without_a_pause_changes_nothing(self, tmp_path, costs):
        rig = _storm_rig(tmp_path, costs)

        assert await _resume(rig) is None
        assert rig.store.get_shadow_storm(PROJECT_ID).resumed_at is None
        assert rig.events_of(EventType.shadow_storm_resumed) == []

    @pytest.mark.asyncio
    async def test_a_resume_while_the_condition_holds_pauses_again_with_a_second_escalation(
        self, tmp_path, costs,
    ):
        rig = await _tripped_streak(tmp_path, costs)

        assert await _resume(rig) is not None
        rig.clock.advance(timedelta(minutes=1))
        await _open_and_finish(rig, *(f'again-{i}' for i in range(_STREAK_LENGTH)))

        assert _causes(rig) == [ShadowStormCause.FAILURE_STREAK, ShadowStormCause.FAILURE_STREAK]
        assert rig.store.get_shadow_storm(PROJECT_ID).cause is ShadowStormCause.FAILURE_STREAK

    @pytest.mark.parametrize(
        'breaker,expected',
        [
            (_S.AWAITING_REFERENCE, []),
            (_S.SETTLED, []),
            (_S.FAILED, [ShadowStormCause.FAILURE_STREAK]),
        ],
        ids=['awaiting', 'settled', 'control-failed'],
    )
    @pytest.mark.asyncio
    async def test_a_completed_run_breaks_the_streak(self, tmp_path, costs, breaker, expected):
        rig = _storm_rig(tmp_path, costs, failure_streak_pause=_STREAK_LENGTH)
        _seed(rig, breaker, task_id='breaker')
        for i in range(_STREAK_LENGTH - 1):
            _seed(rig, _S.FAILED, task_id=f'failed-{i}')

        await rig.coordinator.expire(rig.clock.now())

        assert _causes(rig) == expected
        assert rig.coordinator.storm_state().paused is bool(expected)


class TestLostToRestartsIsOutsideTheStreak:
    """A cell lost to restarts says nothing about its candidate (task 11773)."""

    @staticmethod
    def _real_then_lost(tmp_path, costs) -> CoordinatorRig:
        rig = _storm_rig(tmp_path, costs, failure_streak_pause=2)
        _seed(rig, _S.FAILED, task_id='real-1')
        _seed(rig, _S.FAILED, task_id='lost-1', reason='lost_to_restarts')
        return rig

    @pytest.mark.asyncio
    async def test_a_lost_cell_does_not_extend_a_failure_streak(self, tmp_path, costs):
        rig = self._real_then_lost(tmp_path, costs)

        await rig.coordinator.expire(rig.clock.now())

        assert _causes(rig) == []
        assert rig.coordinator.storm_state().paused is False

    @pytest.mark.asyncio
    async def test_a_lost_cell_does_not_break_a_failure_streak(self, tmp_path, costs):
        rig = self._real_then_lost(tmp_path, costs)
        _seed(rig, _S.FAILED, task_id='real-2')

        await rig.coordinator.expire(rig.clock.now())

        assert _causes(rig) == [ShadowStormCause.FAILURE_STREAK]
        [trip] = rig.escalator.trips
        assert 'seed-real-1' in trip.detail
        assert 'seed-real-2' in trip.detail
        assert 'seed-lost-1' not in trip.detail


class TestCostGuardsEscape:
    @pytest.mark.asyncio
    async def test_seat_cells_count_their_plan_basis_dollars_under_the_cap(self, tmp_path, costs):
        rig = _budget_rig(tmp_path, costs, _METERED_CANDIDATE, _priced_on(SHEET))
        _runs_record(rig, tmp_path, _METERED_CANDIDATE, _SEAT_ROLES, cost_usd=0.6)

        opened = await _open_and_finish(rig, 'budget-a', 'budget-b')

        assert len(opened) == 2
        assert [cell.cost_usd for cell in _cells(rig)] == [0.6, 0.6]
        assert _causes(rig) == []
        assert rig.coordinator.storm_state().paused is False

    @pytest.mark.asyncio
    async def test_without_a_sheet_the_same_cells_trip_at_list_dollars_naming_why(self, tmp_path, costs):
        rig = _budget_rig(tmp_path, costs, _METERED_CANDIDATE, _priced_on(_NO_SHEET))
        _runs_record(rig, tmp_path, _METERED_CANDIDATE, _SEAT_ROLES, cost_usd=0.6)

        await _open_and_finish(rig, 'budget-a', 'budget-b')

        assert _causes(rig) == [ShadowStormCause.DAILY_BUDGET]
        [trip] = rig.escalator.trips
        assert '1.20 USD at list dollars over 2 cells' in trip.detail
        assert _NO_SHEET.reason in trip.detail
        assert rig.coordinator.storm_state().paused is True

    @pytest.mark.asyncio
    async def test_credit_plan_cells_count_their_credits_and_trip(self, tmp_path, costs):
        rig = _budget_rig(tmp_path, costs, _SUBSCRIPTION_CANDIDATE, _priced_on(SHEET))
        _runs_record(
            rig, tmp_path, _SUBSCRIPTION_CANDIDATE, _GLM_ROLES, cost_usd=0.4, cost_credits=60.0,
        )

        await _open_and_finish(rig, 'budget-a', 'budget-b')

        assert [(cell.cost_basis, cell.cost_credits) for cell in _cells(rig)] == [
            (CostBasis.SUBSCRIPTION, 60.0),
        ] * 2
        assert _causes(rig) == [ShadowStormCause.DAILY_BUDGET]
        assert rig.coordinator.storm_state().paused is True

    @pytest.mark.asyncio
    async def test_a_pricer_that_raises_still_trips_at_list_dollars(self, tmp_path, costs):
        def broken(cells):
            raise RuntimeError('pricer broke')

        rig = _budget_rig(tmp_path, costs, _METERED_CANDIDATE, broken)
        _runs_record(rig, tmp_path, _METERED_CANDIDATE, _SEAT_ROLES, cost_usd=0.6)

        await _open_and_finish(rig, 'budget-a', 'budget-b')

        assert _causes(rig) == [ShadowStormCause.DAILY_BUDGET]
        [trip] = rig.escalator.trips
        assert 'RuntimeError' in trip.detail and 'pricer broke' in trip.detail

    @pytest.mark.parametrize(
        'candidate,expected',
        [
            (_METERED_CANDIDATE, [ShadowStormCause.COST_RATIO]),
            (_SUBSCRIPTION_CANDIDATE, []),
        ],
        ids=['metered', 'subscription'],
    )
    @pytest.mark.asyncio
    async def test_the_cost_ratio_trips_only_on_a_production_basis_arm(
        self, tmp_path, costs, candidate, expected,
    ):
        rig = _storm_rig(tmp_path, costs, candidates=[candidate], cost_ratio_ceiling=3.0)
        rig.runner.default = completed(cost_usd=4.0)
        tasks = ('ratio-a', 'ratio-b')
        for task_id in tasks:
            await _seed_production_cost(costs, task_id, 1.0)
        await _open_and_finish(rig, *tasks)

        for task_id in tasks:
            await rig.coordinator.on_merge_finalized(
                {'task_id': task_id, 'state': 'done', 'merge_sha': 'f' * 40},
            )

        assert {cell.state for cell in _cells(rig)} == {_S.SETTLED}
        assert _causes(rig) == expected
        assert rig.coordinator.storm_state().paused is bool(expected)


class _AnnouncingEscalator(RecordingEscalator):
    """A recording escalator that also signals, thread-safely, once a trip is filed."""

    def __init__(self) -> None:
        super().__init__()
        self.announced = threading.Event()

    async def __call__(self, trip: StormTrip) -> None:
        await super().__call__(trip)
        self.announced.set()


class _ParkedEscalator(RecordingEscalator):
    """A recording escalator whose filing hangs until the test releases it."""

    def __init__(self) -> None:
        super().__init__()
        self.filing = asyncio.Event()
        self.release = asyncio.Event()

    async def __call__(self, trip: StormTrip) -> None:
        await super().__call__(trip)
        self.filing.set()
        await self.release.wait()


class TestConcurrentStormEvaluations:
    @pytest.mark.asyncio
    async def test_a_stale_calm_snapshot_does_not_overwrite_a_concurrent_pause(
        self, tmp_path, costs, monkeypatch,
    ):
        escalator = _AnnouncingEscalator()
        rig = build_coordinator(
            tmp_path, costs, config=shadow_config(daily_budget_usd=1.0), escalator=escalator,
        )
        _seed(rig, _S.AWAITING_REFERENCE, task_id='budget-a', cost_usd=0.6)
        loop = asyncio.get_running_loop()
        snapshot_taken = asyncio.Event()
        held: list[bool] = []
        find = rig.store.find_shadow_cells

        def find_then_hold(query: ShadowCellQuery) -> list[ShadowCell]:
            cells = find(query)
            is_budget_window = query.opened_since is not None and query.states is None
            if is_budget_window and not held:
                held.append(True)
                loop.call_soon_threadsafe(snapshot_taken.set)
                escalator.announced.wait(timeout=1.0)
            return cells

        monkeypatch.setattr(rig.store, 'find_shadow_cells', find_then_hold)

        try:
            evaluation_a = asyncio.create_task(rig.coordinator.expire(rig.clock.now()))
            await wait_responsive(snapshot_taken.wait(), label='the first storm snapshot is held')
            _seed(rig, _S.AWAITING_REFERENCE, task_id='budget-b', cost_usd=0.6)
            await rig.coordinator.expire(rig.clock.now())
            await evaluation_a
        finally:
            escalator.announced.set()

        assert _causes(rig) == [ShadowStormCause.DAILY_BUDGET]
        assert rig.coordinator.storm_state() == StormState.of(rig.store.get_shadow_storm(PROJECT_ID))
        assert rig.coordinator.storm_state().paused is True

    @pytest.mark.asyncio
    async def test_a_stale_paused_snapshot_does_not_overwrite_a_concurrent_resume(
        self, tmp_path, costs, monkeypatch,
    ):
        rig = await _tripped_streak(tmp_path, costs)
        loop = asyncio.get_running_loop()
        snapshot_taken = asyncio.Event()
        resumed = threading.Event()
        held: list[bool] = []
        get = rig.store.get_shadow_storm

        def get_then_hold(project_id: str) -> ShadowStormRecord:
            storm = get(project_id)
            if storm.paused and not held:
                held.append(True)
                loop.call_soon_threadsafe(snapshot_taken.set)
                resumed.wait(timeout=1.0)
            return storm

        monkeypatch.setattr(rig.store, 'get_shadow_storm', get_then_hold)

        evaluation = asyncio.create_task(rig.coordinator.expire(rig.clock.now()))
        await wait_responsive(snapshot_taken.wait(), label='a paused storm snapshot is held')
        try:
            assert await _resume(rig) is not None
        finally:
            resumed.set()
        await evaluation

        assert rig.store.get_shadow_storm(PROJECT_ID).paused is False
        assert rig.coordinator.storm_state() == StormState(paused=False, cause=None, detail=None)
        assert len(rig.escalator.trips) == 1

    @staticmethod
    async def _cancel_a_held_resume(rig: CoordinatorRig, monkeypatch, *, cancels: int) -> None:
        """Hold resume's store write in its thread, cancel the resume *cancels* times, run an evaluation, release.

        An evaluation the storm lock does not hold back finishes while the write
        is held; it is given a bounded wait to do so before the release.
        """
        loop = asyncio.get_running_loop()
        entered = asyncio.Event()
        release = threading.Event()
        lift = rig.store.resume_shadow_storm

        def held_lift(project_id: str, at) -> bool:
            loop.call_soon_threadsafe(entered.set)
            release.wait(timeout=_HELD_WRITE_HANG_GUARD_S)
            return lift(project_id, at)

        monkeypatch.setattr(rig.store, 'resume_shadow_storm', held_lift)
        rig.clock.advance(timedelta(minutes=5))

        resuming = asyncio.create_task(_resume(rig))
        try:
            await wait_responsive(entered.wait(), label='the resume write is held in its thread')
            for _ in range(cancels):
                resuming.cancel()
                await asyncio.sleep(0)
                await asyncio.sleep(0)
            evaluation = asyncio.create_task(rig.coordinator.expire(rig.clock.now()))
            await asyncio.wait({evaluation}, timeout=_UNLOCKED_EVALUATION_WINDOW_S)
        finally:
            release.set()
        with pytest.raises(asyncio.CancelledError):
            await resuming
        await evaluation

    @staticmethod
    def _assert_the_lift_landed_and_agrees(rig: CoordinatorRig) -> None:
        assert rig.coordinator.storm_state() == StormState.of(rig.store.get_shadow_storm(PROJECT_ID))
        assert rig.store.get_shadow_storm(PROJECT_ID).paused is False
        assert len(rig.events_of(EventType.shadow_storm_resumed)) == 1
        assert len(rig.escalator.trips) == 1

    @pytest.mark.asyncio
    async def test_a_cancelled_resume_holds_the_storm_lock_until_its_write_lands(
        self, tmp_path, costs, monkeypatch,
    ):
        rig = await _tripped_streak(tmp_path, costs)

        await self._cancel_a_held_resume(rig, monkeypatch, cancels=1)

        self._assert_the_lift_landed_and_agrees(rig)

    @pytest.mark.asyncio
    async def test_a_second_cancel_does_not_abandon_the_wait_for_the_landing(
        self, tmp_path, costs, monkeypatch,
    ):
        rig = await _tripped_streak(tmp_path, costs)

        await self._cancel_a_held_resume(rig, monkeypatch, cancels=2)

        self._assert_the_lift_landed_and_agrees(rig)

    @pytest.mark.asyncio
    async def test_a_hung_storm_escalation_does_not_hold_the_operators_resume(
        self, tmp_path, costs,
    ):
        escalator = _ParkedEscalator()
        rig = build_coordinator(
            tmp_path, costs, config=shadow_config(daily_budget_usd=1.0), escalator=escalator,
        )
        _seed(rig, _S.AWAITING_REFERENCE, task_id='over-budget', cost_usd=1.2)

        evaluation = asyncio.create_task(rig.coordinator.expire(rig.clock.now()))
        try:
            await wait_responsive(escalator.filing.wait(), label='the storm escalation is parked')
            resumed = await wait_responsive(
                _resume(rig), label='resume while the storm escalation hangs',
            )
            still_filing = not evaluation.done()
        finally:
            escalator.release.set()
        await evaluation

        assert resumed is not None and resumed.cause is ShadowStormCause.DAILY_BUDGET
        assert still_filing is True
        assert _causes(rig) == [ShadowStormCause.DAILY_BUDGET]
        assert rig.store.get_shadow_storm(PROJECT_ID).paused is False
        assert rig.coordinator.storm_state() == StormState(paused=False, cause=None, detail=None)


async def _unreadable_cost(project_id: str, task_ids, **_: object) -> float:
    raise sqlite3.OperationalError('database is locked')


class TestUnreadableCostStore:
    """INV-4: an unreadable cost store skips the ratio, keeps the other guards, and is bounded."""

    @pytest.mark.asyncio
    async def test_the_ratio_is_skipped_and_the_streak_still_trips(
        self, tmp_path, costs, monkeypatch,
    ):
        streak = COST_UNREADABLE_PAUSE - 1
        rig = _storm_rig(
            tmp_path, costs,
            failure_streak_pause=streak, cost_ratio_ceiling=3.0, daily_budget_usd=100.0,
        )
        await _seed_production_cost(costs, 'pricey', 1.0)
        _seed(rig, _S.SETTLED, task_id='pricey', cost_usd=9.0)
        monkeypatch.setattr(costs, 'tasks_invocation_cost', _unreadable_cost)
        _fail_every_run(rig)

        await _open_and_finish(rig, _STREAK_TASKS[0])

        assert rig.escalator.trips == []

        await _open_and_finish(rig, *_STREAK_TASKS[1:streak])

        assert _causes(rig) == [ShadowStormCause.FAILURE_STREAK]

    @pytest.mark.asyncio
    async def test_a_store_unreadable_for_long_enough_pauses_once(
        self, tmp_path, costs, monkeypatch,
    ):
        rig = _storm_rig(tmp_path, costs)
        _seed(rig, _S.SETTLED, task_id='settled')
        monkeypatch.setattr(costs, 'tasks_invocation_cost', _unreadable_cost)

        for _ in range(COST_UNREADABLE_PAUSE - 1):
            await rig.coordinator.expire(rig.clock.now())
        assert rig.escalator.trips == []

        await rig.coordinator.expire(rig.clock.now())
        await rig.coordinator.expire(rig.clock.now())

        assert _causes(rig) == [ShadowStormCause.COST_UNREADABLE]
        assert rig.store.get_shadow_storm(PROJECT_ID).cause is ShadowStormCause.COST_UNREADABLE

    @pytest.mark.asyncio
    async def test_a_resume_restarts_the_count(self, tmp_path, costs, monkeypatch):
        rig = _storm_rig(tmp_path, costs)
        _seed(rig, _S.SETTLED, task_id='settled')
        monkeypatch.setattr(costs, 'tasks_invocation_cost', _unreadable_cost)
        for _ in range(COST_UNREADABLE_PAUSE):
            await rig.coordinator.expire(rig.clock.now())

        cleared = await _resume(rig)
        assert cleared is not None and cleared.cause is ShadowStormCause.COST_UNREADABLE
        rig.clock.advance(timedelta(minutes=1))
        _seed(rig, _S.SETTLED, task_id='settled-after-resume')
        await rig.coordinator.expire(rig.clock.now())

        assert rig.coordinator.storm_state().paused is False
        assert len(rig.escalator.trips) == 1

    @pytest.mark.asyncio
    async def test_a_successful_read_restarts_the_count(self, tmp_path, costs, monkeypatch):
        rig = _storm_rig(tmp_path, costs)
        _seed(rig, _S.SETTLED, task_id='settled')
        readable = [False] * (COST_UNREADABLE_PAUSE - 1) + [True] + [False] * (COST_UNREADABLE_PAUSE - 1)

        async def sometimes_unreadable(project_id: str, task_ids, **_: object) -> float:
            if not readable.pop(0):
                raise sqlite3.OperationalError('database is locked')
            return 1.0

        monkeypatch.setattr(costs, 'tasks_invocation_cost', sometimes_unreadable)

        for _ in range(2 * COST_UNREADABLE_PAUSE - 1):
            await rig.coordinator.expire(rig.clock.now())

        assert readable == []
        assert rig.escalator.trips == []


@pytest.mark.asyncio
async def test_a_failing_escalation_leaves_the_pause_standing(tmp_path, costs, caplog):
    rig = _storm_rig(tmp_path, costs, failure_streak_pause=_STREAK_LENGTH)
    rig.escalator.raises = RuntimeError('escalation server down')
    _fail_every_run(rig)

    with caplog.at_level(logging.ERROR, logger='orchestrator.shadow_eval'):
        await _open_and_finish(rig, *_STREAK_TASKS)

    assert len(rig.escalator.trips) == 1
    assert rig.coordinator.storm_state().paused is True
    assert rig.store.get_shadow_storm(PROJECT_ID).cause is ShadowStormCause.FAILURE_STREAK
    assert any(
        record.levelno == logging.ERROR
        and record.exc_info is not None
        and record.exc_info[1] is rig.escalator.raises
        for record in caplog.records
    )

    after = restarted(rig, tmp_path, costs, run_id='run-after-restart')
    await after.coordinator.reconcile_on_start()

    assert after.escalator.trips == []
    assert after.coordinator.storm_state().paused is True
