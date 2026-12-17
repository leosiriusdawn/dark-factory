"""Expiry and restart reconciliation (plans/live-shadow-eval-prd.md C1/C2, row 6, INV-6/7/8).

No cell is left open: an awaiting cell past its deadline expires through a
bounded sweep that names what it deferred, and on start every held cell whose
run is gone re-runs from scratch or ends lost to restarts (task 11773).
"""

from __future__ import annotations

import asyncio
from datetime import datetime, timedelta
from pathlib import Path

import pytest
import pytest_asyncio
from _orch_helpers import wait_responsive
from _shadow_coordinator_doubles import (
    INCUMBENTS,
    PROJECT_ID,
    RUN_ID,
    START,
    CoordinatorRig,
    FakeClock,
    FakeRunner,
    blank_token_endpoint_config,
    build_coordinator,
    make_task,
    restarted,
    shadow_config,
)
from _steward_shadow_doubles import steward_cell
from shared.cost_store import CostStore
from shared.psi import PsiSample

from orchestrator.config import PsiAdmissionConfig
from orchestrator.event_store import EventType
from orchestrator.run_store import ShadowCell, ShadowCellInputs, ShadowCellQuery
from orchestrator.shadow_eval import EXPIRE_BATCH_LIMIT, ExpireSweep, RestartSweep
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
_HELD = frozenset(state for state in ShadowCellState if state.held_by_run)


@pytest_asyncio.fixture
async def costs(tmp_path):
    async with CostStore(tmp_path / 'runs.db') as store:
        yield store


@pytest_asyncio.fixture
async def rig(tmp_path, costs) -> CoordinatorRig:
    return build_coordinator(tmp_path, costs)


def _seeded(index: int, *, state: ShadowCellState, run_id: str | None = 'run-dead') -> ShadowCell:
    opened_at = START - timedelta(hours=200) + timedelta(minutes=index)
    return ShadowCell(
        cell_id=f'01JSEED{index:03d}',
        project_id=PROJECT_ID,
        task_id=f'task-{index:03d}',
        shape=ShadowShape.IMPLEMENTER,
        candidate='claude-sonnet-max',
        incumbent=INCUMBENTS[ShadowShape.IMPLEMENTER],
        stratum=('df', 'feature', 'full'),
        base_sha='a' * 40,
        state=state,
        cost_basis=CostBasis.METERED,
        configured_model='sonnet',
        plan_source=PlanSource.PRODUCTION,
        run_id=run_id,
        opened_at=opened_at,
        settle_deadline=opened_at + timedelta(hours=168),
    )


def _row(rig: CoordinatorRig, cell_id: str) -> ShadowCell:
    cell = rig.store.get_shadow_cell(cell_id)
    assert cell is not None
    return cell


@pytest.mark.asyncio
async def test_an_overdue_awaiting_cell_expires_and_is_never_reopened(rig):
    task = make_task('5387')
    [cell_id] = await rig.coordinator.on_phase(task, WorkflowState.PLAN, entering=False)
    await rig.coordinator.join()
    deadline = _row(rig, cell_id).settle_deadline
    rig.clock.advance(deadline - rig.clock.now() + timedelta(seconds=1))
    now = rig.clock.now()

    sweep = await rig.coordinator.expire(now)

    assert sweep == ExpireSweep(expired=(cell_id,), deferred=())
    row = _row(rig, cell_id)
    assert row.state is _S.EXPIRED
    assert row.reason == 'settle_deadline'
    assert row.settled_at == now
    [event] = rig.events_of(EventType.shadow_cell_settled)
    assert event['data']['cell_id'] == cell_id
    assert (event['data']['state'], event['data']['reason']) == ('expired', 'settle_deadline')

    landing = {'task_id': '5387', 'state': 'done', 'merge_sha': 'f' * 40}
    assert await rig.coordinator.on_merge_finalized(landing) == []
    assert await rig.coordinator.on_phase(task, WorkflowState.PLAN, entering=False) == []
    skipped = rig.events_of(EventType.shadow_cell_skipped)
    assert [row['data']['reason'] for row in skipped] == ['already_open']
    assert len(rig.store.find_shadow_cells(ShadowCellQuery(project_id=PROJECT_ID))) == 1


@pytest.mark.asyncio
async def test_a_cell_inside_its_deadline_is_untouched(rig):
    [cell_id] = await rig.coordinator.on_phase(make_task('5387'), WorkflowState.PLAN, entering=False)
    await rig.coordinator.join()
    before = _row(rig, cell_id)

    sweep = await rig.coordinator.expire(before.settle_deadline - timedelta(seconds=1))

    assert sweep == ExpireSweep(expired=(), deferred=())
    assert _row(rig, cell_id) == before


@pytest.mark.asyncio
async def test_the_sweep_is_bounded_and_names_what_it_deferred(rig):
    seeded = [
        _seeded(i, state=_S.AWAITING_REFERENCE) for i in range(EXPIRE_BATCH_LIMIT + 3)
    ]
    for cell in reversed(seeded):
        rig.store.insert_shadow_cell(cell)
    now = START

    first = await rig.coordinator.expire(now)

    ids = [cell.cell_id for cell in seeded]
    assert first.expired == tuple(ids[:EXPIRE_BATCH_LIMIT])
    assert first.deferred == tuple(ids[EXPIRE_BATCH_LIMIT:])
    assert all(_row(rig, cell_id).state is _S.AWAITING_REFERENCE for cell_id in first.deferred)

    second = await rig.coordinator.expire(now)

    assert second == ExpireSweep(expired=tuple(ids[EXPIRE_BATCH_LIMIT:]), deferred=())
    assert all(_row(rig, cell_id).state is _S.EXPIRED for cell_id in ids)
    assert len(rig.events_of(EventType.shadow_cell_settled)) == len(ids)


@pytest.fixture
def restart_rows(rig) -> dict[str, ShadowCell]:
    rows = {
        'dead-sampled': _seeded(0, state=_S.SAMPLED),
        'dead-opened': _seeded(1, state=_S.OPENED),
        'dead-running': _seeded(2, state=_S.RUNNING),
        'no-run-id': _seeded(3, state=_S.RUNNING, run_id=None),
        'dead-awaiting': _seeded(4, state=_S.AWAITING_REFERENCE),
        'own-running': _seeded(5, state=_S.RUNNING, run_id=RUN_ID),
    }
    for cell in rows.values():
        rig.store.insert_shadow_cell(cell)
    return rows


_ORPHANS = ('dead-sampled', 'dead-opened', 'dead-running', 'no-run-id')


@pytest.mark.asyncio
async def test_a_held_cell_of_a_gone_run_opened_with_nothing_kept_is_lost(rig, restart_rows):
    sweep = await rig.coordinator.reconcile_on_start()

    assert sweep.reopened == ()
    assert sorted(sweep.lost) == sorted(restart_rows[name].cell_id for name in _ORPHANS)
    for name in _ORPHANS:
        row = _row(rig, restart_rows[name].cell_id)
        assert row.state is _S.FAILED
        assert row.reason == 'lost_to_restarts'
        assert row.settled_at is None
    ended = rig.events_of(EventType.shadow_cell_ended)
    assert sorted(event['data']['cell_id'] for event in ended) == sorted(sweep.lost)
    assert {event['data']['reason'] for event in ended} == {'lost_to_restarts'}
    assert {event['data']['rerun_refused'] for event in ended} == {'task_not_kept'}
    assert rig.runner.prepared == []


@pytest.mark.asyncio
async def test_settle_and_expire_own_an_awaiting_cell_not_its_run(rig, restart_rows):
    rig.store.insert_shadow_cell(
        _orphan(rig, cell_id='01JRERUNNABLE', task_id='rerun'), inputs=_kept('rerun'),
    )

    await rig.coordinator.reconcile_on_start()
    await rig.coordinator.join()

    assert _row(rig, restart_rows['dead-awaiting'].cell_id) == restart_rows['dead-awaiting']
    assert _row(rig, restart_rows['own-running'].cell_id) == restart_rows['own-running']


@pytest.mark.asyncio
async def test_after_reconcile_only_this_run_holds_cells(rig, restart_rows):
    rerunnable = _orphan(rig, cell_id='01JRERUNNABLE', task_id='rerun')
    rig.store.insert_shadow_cell(rerunnable, inputs=_kept(rerunnable.task_id))

    sweep = await rig.coordinator.reconcile_on_start()

    assert sweep.reopened == (rerunnable.cell_id,)
    held = rig.store.find_shadow_cells(ShadowCellQuery(project_id=PROJECT_ID, states=_HELD))
    assert {cell.run_id for cell in held} == {RUN_ID}
    assert restart_rows['own-running'].cell_id in {cell.cell_id for cell in held}
    await rig.coordinator.join()


@pytest.mark.asyncio
async def test_reconcile_is_idempotent(rig, restart_rows):
    await rig.coordinator.reconcile_on_start()

    assert await rig.coordinator.reconcile_on_start() == RestartSweep(reopened=(), lost=())
    assert len(rig.events_of(EventType.shadow_cell_ended)) == len(_ORPHANS)


# --------------------------------------------------------------------------- #
# Re-running an interrupted cell from scratch (task 11773)                     #
# --------------------------------------------------------------------------- #

_PLAN_A = {
    'task_id': '5387',
    'steps': [{'id': 'step-1', 'type': 'impl', 'status': 'pending', 'description': 'frozen'}],
    'prerequisites': [],
}
_PLAN_LIVE = {
    'task_id': '5387',
    'steps': [{'id': 'step-1', 'type': 'impl', 'status': 'done', 'description': 'moved on'}],
    'prerequisites': [],
}


def _kept(task_id: str, plan: dict | None = _PLAN_A) -> ShadowCellInputs:
    """What a cell of *task_id* was handed at open, as the store keeps it."""
    return ShadowCellInputs(task=make_task(task_id), plan=plan)


_SEEDED_BASE = 'b' * 40
_DEAD_WORKTREE = Path('/tmp/eval-worktrees/shadow_5387_dead/attempt-1')


def _orphan(
    rig: CoordinatorRig,
    *,
    cell_id: str = '01JORPHANAAAAAAAAAAAAAAAAA',
    task_id: str = '5387',
    shape: ShadowShape = ShadowShape.IMPLEMENTER,
    candidate: str = 'claude-sonnet-max',
    **overrides,
) -> ShadowCell:
    """A cell a hard-killed run held RUNNING, opened an hour before this start."""
    opened_at = rig.clock.now() - timedelta(hours=1)
    fields = {
        'cell_id': cell_id,
        'project_id': PROJECT_ID,
        'task_id': task_id,
        'shape': shape,
        'candidate': candidate,
        'incumbent': INCUMBENTS[shape],
        'stratum': ('df', 'feature', 'full'),
        'base_sha': _SEEDED_BASE,
        'state': _S.RUNNING,
        'cost_basis': CostBasis.METERED,
        'configured_model': 'sonnet',
        'plan_source': PlanSource.PRODUCTION if shape is ShadowShape.IMPLEMENTER else None,
        'run_id': 'run-dead',
        'worktree_path': _DEAD_WORKTREE,
        'opened_at': opened_at,
        'running_at': opened_at + timedelta(minutes=2),
        'settle_deadline': opened_at + timedelta(hours=168),
    }
    fields.update(overrides)
    return ShadowCell(**fields)


@pytest.mark.asyncio
async def test_a_hard_killed_cell_re_runs_from_scratch_on_its_frozen_plan(rig):
    orphan = _orphan(rig)
    rig.store.insert_shadow_cell(orphan, inputs=_kept(orphan.task_id))
    rig.plans.plans['5387'] = _PLAN_LIVE

    sweep = await rig.coordinator.reconcile_on_start()
    await rig.coordinator.join()

    assert sweep == RestartSweep(reopened=(orphan.cell_id,), lost=())
    [request] = rig.runner.prepared
    assert request.cell.cell_id == orphan.cell_id
    assert request.cell.base_sha == _SEEDED_BASE
    assert request.plan == _PLAN_A
    ops = rig.runner.ops
    released_old = ops.index(('release', orphan.cell_id, _DEAD_WORKTREE))
    prepared_new = ops.index(('prepare', orphan.cell_id, None))
    assert released_old < prepared_new
    row = _row(rig, orphan.cell_id)
    assert row.state is _S.AWAITING_REFERENCE
    assert row.attempts == 2
    assert row.run_id == RUN_ID
    assert row.abandoned_cost_usd is None
    assert row.cost_usd == rig.runner.default.cost_usd
    assert row.opened_at == orphan.opened_at
    [opened] = rig.events_of(EventType.shadow_cell_opened)
    assert opened['data']['cell_id'] == orphan.cell_id
    assert opened['data']['attempt'] == 2


def _architect_rig_landed_at(tmp_path, costs, *, opened_after_landing: timedelta):
    """An ARCHITECT orphan, opened *opened_after_landing* after a landing, re-run an hour later.

    A landing's ``finished_at`` is the wall clock at emit, so the fake clock is
    set from it: the orphan opened at landing + *opened_after_landing* and the
    restart comes an hour after the landing.
    """
    config = shadow_config(shapes=[ShadowShape.ARCHITECT], candidates=['architect-opus-max'])
    placeholder = build_coordinator(tmp_path, costs, config=config)
    placeholder.events.emit(EventType.merge_finalized, task_id='5387', data={
        'request_id': 'req-5387', 'branch': 'task/5387', 'state': 'done', 'merge_sha': 'f' * 40,
    })
    landing = placeholder.events.latest_merge_finalized(task_id='5387', cross_run=True)
    assert landing is not None
    landed_at = datetime.fromisoformat(landing['finished_at'])
    rig = build_coordinator(
        tmp_path, costs, config=config, clock=FakeClock(landed_at + timedelta(hours=1)),
        store=placeholder.store,
    )
    opened_at = landed_at + opened_after_landing
    orphan = _orphan(
        rig, shape=ShadowShape.ARCHITECT, candidate='architect-opus-max',
        opened_at=opened_at, running_at=opened_at + timedelta(minutes=1),
        settle_deadline=opened_at + timedelta(hours=168),
    )
    rig.store.insert_shadow_cell(orphan, inputs=_kept('5387', plan=None))
    return rig, orphan


@pytest.mark.asyncio
async def test_a_re_run_settles_at_once_against_a_landing_made_while_it_was_interrupted(
    tmp_path, costs,
):
    rig, orphan = _architect_rig_landed_at(
        tmp_path, costs, opened_after_landing=-timedelta(minutes=30),
    )

    sweep = await rig.coordinator.reconcile_on_start()
    await rig.coordinator.join()

    assert sweep == RestartSweep(reopened=(orphan.cell_id,), lost=())
    [request] = rig.runner.prepared
    assert request.plan is None
    row = _row(rig, orphan.cell_id)
    assert row.state is _S.SETTLED
    assert (row.reference_kind, row.reference_sha) == (ReferenceKind.LANDED, 'f' * 40)
    assert row.attempts == 2
    assert row.opened_at == orphan.opened_at


@pytest.mark.asyncio
async def test_a_re_run_does_not_settle_against_a_landing_made_before_it_opened(
    tmp_path, costs,
):
    rig, orphan = _architect_rig_landed_at(
        tmp_path, costs, opened_after_landing=timedelta(minutes=30),
    )

    sweep = await rig.coordinator.reconcile_on_start()
    await rig.coordinator.join()

    assert sweep == RestartSweep(reopened=(orphan.cell_id,), lost=())
    row = _row(rig, orphan.cell_id)
    assert row.state is _S.AWAITING_REFERENCE
    assert row.attempts == 2


@pytest.mark.asyncio
async def test_a_second_reconcile_re_runs_nothing(rig):
    orphan = _orphan(rig)
    rig.store.insert_shadow_cell(orphan, inputs=_kept(orphan.task_id))
    await rig.coordinator.reconcile_on_start()
    await rig.coordinator.join()

    assert await rig.coordinator.reconcile_on_start() == RestartSweep(reopened=(), lost=())
    await rig.coordinator.join()
    assert len(rig.runner.prepared) == 1


# --------------------------------------------------------------------------- #
# An orphan that cannot or may not re-run is lost to restarts (task 11773)     #
# --------------------------------------------------------------------------- #


def _rerunnable(rig: CoordinatorRig, **overrides) -> ShadowCell:
    """Store a re-runnable orphan: its task and plan kept, its candidate known."""
    cell = _orphan(rig, **overrides)
    rig.store.insert_shadow_cell(cell, inputs=_kept(cell.task_id))
    return cell


def _paused(rig: CoordinatorRig) -> ShadowCell:
    rig.store.pause_shadow_storm(
        PROJECT_ID, ShadowStormCause.FAILURE_STREAK, 'three failures', rig.clock.now(),
    )
    return _rerunnable(rig)


def _budget_spent(rig: CoordinatorRig) -> ShadowCell:
    rig.store.insert_shadow_cell(_orphan(
        rig, cell_id='01JSPENTAAAAAAAAAAAAAAAAAA', task_id='spent',
        state=_S.AWAITING_REFERENCE, run_id=RUN_ID, worktree_path=None,
        run_ended_at=rig.clock.now() - timedelta(minutes=5),
        cost_usd=rig.config.daily_budget_usd,
    ))
    return _rerunnable(rig)


def _saturated(rig: CoordinatorRig) -> ShadowCell:
    rig.host[0] = PsiSample(
        cpu_some10=0.0, mem_some10=0.0, mem_full10=95.0, io_some10=0.0, read_ok=True,
    )
    return _rerunnable(rig)


def _isolation_down(rig: CoordinatorRig) -> ShadowCell:
    rig.isolation[0] = False
    return _rerunnable(rig)


def _no_plan(rig: CoordinatorRig) -> ShadowCell:
    cell = _orphan(rig)
    rig.store.insert_shadow_cell(cell, inputs=_kept(cell.task_id, plan=None))
    return cell


def _nothing_kept(rig: CoordinatorRig) -> ShadowCell:
    cell = _orphan(rig)
    rig.store.insert_shadow_cell(cell)
    return cell


def _blank_credential(rig: CoordinatorRig) -> ShadowCell:
    blank = blank_token_endpoint_config()
    rig.candidates[blank.name] = blank
    return _rerunnable(rig, candidate=blank.name)


def _steward(rig: CoordinatorRig) -> ShadowCell:
    cell = steward_cell(
        state=_S.RUNNING, run_id='run-dead', opened_at=rig.clock.now() - timedelta(hours=1),
        running_at=rig.clock.now() - timedelta(minutes=50),
        settle_deadline=rig.clock.now() + timedelta(hours=100),
    )
    rig.store.insert_shadow_cell(cell)
    return cell


_LOST_CASES = {
    'paused': (_paused, None),
    'budget_exhausted': (_budget_spent, None),
    'host_saturated': (_saturated, None),
    'shape_disabled': (_rerunnable, {'enabled': False}),
    'isolation_unavailable': (_isolation_down, None),
    'plan_not_kept': (_no_plan, None),
    'unknown_candidate': (lambda rig: _rerunnable(rig, candidate='no-such-candidate'), None),
    'no_credentials': (_blank_credential, None),
    'task_not_kept': (_nothing_kept, None),
    'shape_not_rerun': (_steward, None),
    'attempts_spent': (
        lambda rig: _rerunnable(
            rig, attempts=3, abandoned_cost_usd=None, abandoned_cost_credits=None,
        ),
        None,
    ),
}


@pytest.mark.asyncio
@pytest.mark.parametrize('refusal', sorted(_LOST_CASES))
async def test_an_orphan_that_may_not_re_run_is_lost_to_restarts_naming_why(
    tmp_path, costs, refusal,
):
    seed, config = _LOST_CASES[refusal]
    psi = PsiAdmissionConfig(enabled=True, mem_full_avg10=10.0)
    rig = build_coordinator(
        tmp_path, costs, psi_config=psi,
        config=None if config is None else shadow_config(**config),
    )
    orphan = seed(rig)

    sweep = await rig.coordinator.reconcile_on_start()
    await rig.coordinator.join()

    assert sweep == RestartSweep(reopened=(), lost=(orphan.cell_id,))
    row = _row(rig, orphan.cell_id)
    assert (row.state, row.reason) == (_S.FAILED, 'lost_to_restarts')
    assert row.run_ended_at == rig.clock.now()
    assert row.settled_at is None
    assert (row.abandoned_cost_usd, row.abandoned_cost_credits) == (None, None)
    assert rig.runner.prepared == []
    [ended] = rig.events_of(EventType.shadow_cell_ended)
    assert ended['data']['cell_id'] == orphan.cell_id
    assert ended['data']['reason'] == 'lost_to_restarts'
    assert ended['data']['rerun_refused'] == refusal
    assert ended['data']['attempts'] == orphan.attempts


# --------------------------------------------------------------------------- #
# A graceful shutdown leaves held cells for the next start (task 11773)        #
# --------------------------------------------------------------------------- #

_CANDIDATE = 'claude-sonnet-max'


def _blocked_runner(tmp_path) -> FakeRunner:
    """A runner whose implementer run waits until the coordinator is closed under it."""
    runner = FakeRunner(tmp_path / 'eval-worktrees')
    runner.script(ShadowShape.IMPLEMENTER, _CANDIDATE, block=asyncio.Event())
    return runner


async def _close_while_running(rig: CoordinatorRig) -> None:
    await wait_responsive(rig.runner.run_started.wait(), label='the shadow run starts')
    await wait_responsive(rig.coordinator.aclose(), label='the coordinator closes')


@pytest.mark.asyncio
async def test_a_graceful_restart_re_runs_the_cell_it_interrupted(tmp_path, costs):
    rig = build_coordinator(tmp_path, costs, runner=_blocked_runner(tmp_path))
    rig.reader.tasks['5387'] = make_task('5387')
    rig.plans.plans['5387'] = _PLAN_A
    [cell_id] = await rig.coordinator.on_phase(
        make_task('5387'), WorkflowState.PLAN, entering=False, production_plan=_PLAN_A,
    )

    await _close_while_running(rig)

    closed = _row(rig, cell_id)
    assert (closed.state, closed.run_id) == (_S.RUNNING, RUN_ID)
    assert ('release', cell_id, closed.worktree_path) in rig.runner.ops
    assert rig.events_of(EventType.shadow_cell_ended) == []

    rig.plans.plans['5387'] = _PLAN_LIVE
    after = restarted(rig, tmp_path, costs, run_id='run-2')
    sweep = await after.coordinator.reconcile_on_start()
    await after.coordinator.join()

    assert sweep == RestartSweep(reopened=(cell_id,), lost=())
    [request] = after.runner.prepared
    assert request.cell.base_sha == closed.base_sha
    assert request.plan == _PLAN_A
    final = _row(after, cell_id)
    assert (final.state, final.attempts, final.run_id) == (_S.AWAITING_REFERENCE, 2, 'run-2')


@pytest.mark.asyncio
async def test_a_cell_interrupted_by_three_restarts_is_lost_without_pausing_the_storm(
    tmp_path, costs,
):
    config = shadow_config(failure_streak_pause=1)
    rig = build_coordinator(tmp_path, costs, config=config, runner=_blocked_runner(tmp_path))
    rig.reader.tasks['5387'] = make_task('5387')
    [cell_id] = await rig.coordinator.on_phase(
        make_task('5387'), WorkflowState.PLAN, entering=False, production_plan=_PLAN_A,
    )
    await _close_while_running(rig)
    rigs = [rig]
    for attempt in (2, 3):
        rigs.append(restarted(
            rigs[-1], tmp_path, costs, run_id=f'run-{attempt}', runner=_blocked_runner(tmp_path),
        ))
        assert await rigs[-1].coordinator.reconcile_on_start() == RestartSweep(
            reopened=(cell_id,), lost=(),
        )
        await _close_while_running(rigs[-1])
        assert _row(rig, cell_id).attempts == attempt

    fourth = restarted(rigs[-1], tmp_path, costs, run_id='run-4')
    sweep = await fourth.coordinator.reconcile_on_start()
    await fourth.coordinator.join()

    assert sweep == RestartSweep(reopened=(), lost=(cell_id,))
    row = _row(fourth, cell_id)
    assert (row.state, row.reason, row.attempts) == (_S.FAILED, 'lost_to_restarts', 3)
    assert fourth.runner.prepared == []
    assert sum(len(each.runner.prepared) for each in rigs) == 3
    assert fourth.store.get_shadow_storm(PROJECT_ID).paused is False
    assert [trip for each in (*rigs, fourth) for trip in each.escalator.trips] == []


_ARCHITECT_CANDIDATE = 'architect-opus-max'


async def _architect_closed_while_running(
    tmp_path, costs,
) -> tuple[CoordinatorRig, str, dict]:
    """An ARCHITECT cell opened on entering PLAN, then closed gracefully under its run."""
    runner = FakeRunner(tmp_path / 'eval-worktrees')
    runner.script(ShadowShape.ARCHITECT, _ARCHITECT_CANDIDATE, block=asyncio.Event())
    config = shadow_config(shapes=[ShadowShape.ARCHITECT], candidates=[_ARCHITECT_CANDIDATE])
    rig = build_coordinator(tmp_path, costs, config=config, runner=runner)
    opened_from = make_task('5387')
    rig.reader.tasks['5387'] = opened_from
    [cell_id] = await rig.coordinator.on_phase(opened_from, WorkflowState.PLAN, entering=True)
    await _close_while_running(rig)
    return rig, cell_id, opened_from


@pytest.mark.asyncio
@pytest.mark.defect('review:11773:6054e7d873e4')
async def test_a_re_run_is_handed_the_task_it_opened_from_not_the_corrected_one(tmp_path, costs):
    rig, cell_id, opened_from = await _architect_closed_while_running(tmp_path, costs)
    rig.reader.tasks['5387'] = make_task(
        '5387',
        title='Retitled by the planning architect',
        description=(
            'PREMISE CORRECTION (task 5387, recorded by its planning architect at ...).\n...\n\n'
            + opened_from['description']
        ),
    )

    after = restarted(rig, tmp_path, costs, run_id='run-2')
    sweep = await after.coordinator.reconcile_on_start()
    await after.coordinator.join()

    assert sweep == RestartSweep(reopened=(cell_id,), lost=())
    [request] = after.runner.prepared
    assert request.task == opened_from


@pytest.mark.asyncio
async def test_a_re_run_reads_no_live_task_record(tmp_path, costs):
    rig, cell_id, opened_from = await _architect_closed_while_running(tmp_path, costs)
    del rig.reader.tasks['5387']

    after = restarted(rig, tmp_path, costs, run_id='run-2')
    sweep = await after.coordinator.reconcile_on_start()
    await after.coordinator.join()

    assert sweep == RestartSweep(reopened=(cell_id,), lost=())
    [request] = after.runner.prepared
    assert request.task == opened_from
