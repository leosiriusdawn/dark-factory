"""The shadow coordinator's open path and run ends (plans/live-shadow-eval-prd.md C2).

Real RunStore/EventStore/CostStore on one tmp runs.db; only the runner, clock,
escalation sink, host sample and isolation probe are faked.
"""

from __future__ import annotations

import asyncio
import dataclasses
import functools
import logging
import sqlite3
import threading
from datetime import timedelta
from pathlib import Path

import pytest
import pytest_asyncio
from _codex_login_fixture import CountingLoginProbe, codex_sol_candidate
from _orch_helpers import wait_responsive
from _shadow_all_in_seed import RULES, SHEET
from _shadow_budget_seed import write_roles_result
from _shadow_coordinator_doubles import (
    INCUMBENTS,
    PROJECT_ID,
    RUN_ID,
    CoordinatorRig,
    FakeClock,
    FakePlanReader,
    FakeRunner,
    FakeTaskReader,
    RecordingEscalator,
    architect_role_config,
    blank_token_endpoint_config,
    build_coordinator,
    calm_sample,
    completed,
    glm_subscription_config,
    incumbent_implementer_config,
    make_task,
    metered_native_config,
    minimax_metered_config,
    shadow_config,
)
from shared.cost_store import CostStore
from shared.psi import PsiSample

from orchestrator.config import PsiAdmissionConfig
from orchestrator.evals.configs import EvalConfig, get_config_by_name
from orchestrator.evals.live_fixture import live_stratum
from orchestrator.evals.metrics import RoleUnderTest
from orchestrator.evals.shadow_budget_pricing import price_window
from orchestrator.event_store import EventStore, EventType
from orchestrator.run_store import (
    CellChange,
    RunStore,
    ShadowCell,
    ShadowCellInputs,
    ShadowCellQuery,
)
from orchestrator.shadow_budget import BudgetSpend
from orchestrator.shadow_eval import CREDIT_WINDOW, ShadowCoordinator, ShadowCoordinatorDeps
from orchestrator.shadow_open_policy import HostVerdict, cost_basis_of
from orchestrator.shadow_run_contract import CellRunOutcome, RunEnd
from orchestrator.shadow_scoring import ShadowReference, score_architect_cell
from orchestrator.shadow_types import (
    CostBasis,
    PlanSource,
    ReferenceKind,
    ShadowCellState,
    ShadowShape,
)
from orchestrator.workflow_types import WorkflowState

_S = ShadowCellState


@pytest_asyncio.fixture
async def costs(tmp_path):
    async with CostStore(tmp_path / 'runs.db') as store:
        yield store


def _cells(rig: CoordinatorRig) -> list[ShadowCell]:
    return rig.store.find_shadow_cells(ShadowCellQuery(project_id=PROJECT_ID))


def _only_cell(rig: CoordinatorRig) -> ShadowCell:
    cells = _cells(rig)
    assert len(cells) == 1, cells
    return cells[0]


def _skip_reasons(rig: CoordinatorRig) -> list[str]:
    return [row['data']['reason'] for row in rig.events_of(EventType.shadow_cell_skipped)]


async def _plan_exit(rig: CoordinatorRig, task: dict) -> list[str]:
    return await rig.coordinator.on_phase(task, WorkflowState.PLAN, entering=False)


@pytest.mark.asyncio
async def test_a_sampled_out_trigger_opens_nothing_and_says_why(tmp_path, costs):
    config = shadow_config(
        sample_rate=0.0, candidates=['claude-sonnet-max', 'glm-5.3-endpoint'],
    )
    rig = build_coordinator(tmp_path, costs, config=config)

    opened = await _plan_exit(rig, make_task('5387'))
    await rig.coordinator.join()

    assert opened == []
    assert _cells(rig) == []
    skipped = rig.events_of(EventType.shadow_cell_skipped)
    assert sorted((row['data']['shape'], row['data']['candidate']) for row in skipped) == [
        ('implementer', 'claude-sonnet-max'),
        ('implementer', 'glm-5.3-endpoint'),
    ]
    assert {row['data']['reason'] for row in skipped} == {'sampled_out'}
    assert {row['task_id'] for row in skipped} == {'5387'}
    assert rig.runner.prepared == []
    assert rig.runner.ran == []


@pytest.mark.asyncio
async def test_a_disabled_coordinator_opens_nothing_and_emits_nothing(tmp_path, costs):
    rig = build_coordinator(tmp_path, costs, config=shadow_config(enabled=False))

    assert await _plan_exit(rig, make_task('5387')) == []
    assert _cells(rig) == []
    assert rig.events_of(EventType.shadow_cell_skipped) == []


@pytest.mark.asyncio
async def test_the_happy_path_drives_a_cell_to_awaiting_reference(tmp_path, costs):
    rig = build_coordinator(tmp_path, costs)
    rig.runner.default = completed(
        result_path=tmp_path / 'results' / 'cell.json', cost_usd=0.4, cost_credits=0.0,
    )
    task = make_task('5387')

    opened = await _plan_exit(rig, task)
    await rig.coordinator.join()

    cell = _only_cell(rig)
    assert opened == [cell.cell_id]
    assert cell.state is _S.AWAITING_REFERENCE
    assert cell.worktree_path == rig.runner.worktree_for(rig.runner.prepared[0])
    assert cell.running_at is not None
    assert cell.settled_at is None
    assert (cell.result_path, cell.cost_usd, cell.cost_credits) == (
        tmp_path / 'results' / 'cell.json',
        0.4,
        0.0,
    )
    assert cell.run_id == RUN_ID
    assert cell.owner == 'shadow_coordinator'
    assert cell.settle_deadline == cell.opened_at + timedelta(hours=rig.config.settle_deadline_hours)
    assert cell.stratum == live_stratum(task, project=PROJECT_ID)
    assert cell.incumbent == INCUMBENTS[ShadowShape.IMPLEMENTER]
    assert cell.plan_source is PlanSource.PRODUCTION
    assert cell.cost_basis is cost_basis_of(metered_native_config())
    assert cell.base_sha == 'a' * 40

    opened_events = rig.events_of(EventType.shadow_cell_opened)
    assert len(opened_events) == 1
    assert opened_events[0]['task_id'] == '5387'
    assert opened_events[0]['data']['cell_id'] == cell.cell_id
    assert opened_events[0]['data']['host'] == HostVerdict.CLEAR.value

    [request] = rig.runner.ran
    assert request.task == task
    assert request.candidate.name == 'claude-sonnet-max'
    assert request.cell.cell_id == cell.cell_id


@pytest.mark.asyncio
async def test_an_unreadable_host_opens_and_the_event_records_it(tmp_path, costs):
    rig = build_coordinator(tmp_path, costs)
    rig.host[0] = dataclasses.replace(rig.host[0], read_ok=False, mem_some10=99.0, io_some10=99.0)

    await _plan_exit(rig, make_task('5387'))
    await rig.coordinator.join()

    [event] = rig.events_of(EventType.shadow_cell_opened)
    assert event['data']['host'] == HostVerdict.UNREADABLE.value


@pytest.mark.asyncio
async def test_a_second_identical_trigger_skips_already_open(tmp_path, costs):
    rig = build_coordinator(tmp_path, costs)
    task = make_task('5387')

    await _plan_exit(rig, task)
    await rig.coordinator.join()
    second = await _plan_exit(rig, task)
    await rig.coordinator.join()

    assert second == []
    assert len(_cells(rig)) == 1
    assert _skip_reasons(rig) == ['already_open']
    assert len(rig.runner.ran) == 1


@pytest.mark.asyncio
async def test_a_subscription_candidate_records_its_basis_and_credits(tmp_path, costs):
    rig = build_coordinator(tmp_path, costs, config=shadow_config(candidates=['glm-5.3-endpoint']))
    rig.runner.default = completed(cost_usd=0.0001, cost_credits=812.5)

    await _plan_exit(rig, make_task('5387'))
    await rig.coordinator.join()

    cell = _only_cell(rig)
    assert cell.cost_basis is CostBasis.SUBSCRIPTION
    assert cell.cost_credits == 812.5
    assert cell.state is _S.AWAITING_REFERENCE


@pytest.mark.parametrize(
    ('candidate', 'configured_model'),
    [('minimax-m3.1-flash-endpoint', 'MiniMax-M3.1-Flash'), ('claude-sonnet-max', 'sonnet')],
)
@pytest.mark.asyncio
async def test_an_opened_cell_records_its_candidates_configured_model(
    tmp_path, costs, candidate, configured_model,
):
    rig = build_coordinator(tmp_path, costs, config=shadow_config(candidates=[candidate]))

    await _plan_exit(rig, make_task('8086'))
    await rig.coordinator.join()

    assert _only_cell(rig).configured_model == configured_model


@pytest.mark.asyncio
async def test_a_completed_run_records_the_served_model(tmp_path, costs):
    rig = build_coordinator(
        tmp_path, costs, config=shadow_config(candidates=['minimax-m3.1-flash-endpoint']),
    )
    rig.runner.default = completed(served_model='MiniMax-M3.1-Flash-20261019')

    await _plan_exit(rig, make_task('8086'))
    await rig.coordinator.join()

    cell = _only_cell(rig)
    assert cell.state is _S.AWAITING_REFERENCE
    assert (cell.configured_model, cell.served_model) == (
        'MiniMax-M3.1-Flash', 'MiniMax-M3.1-Flash-20261019',
    )


@pytest.mark.asyncio
async def test_a_run_that_cannot_observe_its_model_leaves_served_model_unset(tmp_path, costs):
    rig = build_coordinator(tmp_path, costs)

    await _plan_exit(rig, make_task('8086'))
    await rig.coordinator.join()

    cell = _only_cell(rig)
    assert cell.state is _S.AWAITING_REFERENCE
    assert cell.served_model is None


@pytest.mark.asyncio
async def test_a_capped_run_still_records_its_served_model(tmp_path, costs):
    rig = build_coordinator(tmp_path, costs, config=shadow_config(candidates=['glm-5.3-endpoint']))
    rig.runner.script(
        ShadowShape.IMPLEMENTER, 'glm-5.3-endpoint',
        outcome=CellRunOutcome(end=RunEnd.USAGE_CAP, served_model='glm-5.3'),
    )

    await _plan_exit(rig, make_task('8086'))
    await rig.coordinator.join()

    cell = _only_cell(rig)
    assert cell.state is _S.CAP_EXCLUDED
    assert cell.served_model == 'glm-5.3'


@pytest.mark.asyncio
async def test_an_unresolvable_candidate_is_a_named_skip(tmp_path, costs):
    rig = build_coordinator(tmp_path, costs, config=shadow_config(candidates=['no-such-candidate']))

    assert await _plan_exit(rig, make_task('5387')) == []

    assert _cells(rig) == []
    assert _skip_reasons(rig) == ['unknown_candidate']


@pytest.mark.asyncio
async def test_a_task_without_a_base_sha_is_a_named_skip(tmp_path, costs):
    rig = build_coordinator(tmp_path, costs)

    assert await _plan_exit(rig, make_task('5387', base_sha=None)) == []

    assert _cells(rig) == []
    assert _skip_reasons(rig) == ['no_base_sha']


@pytest.mark.asyncio
async def test_a_blank_credential_is_a_named_skip(tmp_path, costs):
    blank = blank_token_endpoint_config()
    rig = build_coordinator(
        tmp_path, costs,
        config=shadow_config(candidates=[blank.name]),
        candidates={blank.name: blank},
    )

    assert await _plan_exit(rig, make_task('5387')) == []
    assert _skip_reasons(rig) == ['no_credentials']


@pytest.mark.asyncio
@pytest.mark.parametrize(('base_url', 'api_key'), [
    ('https://token-plan-sgp.xiaomimimo.com/anthropic', ''),
    (None, 'tp-test'),
], ids=['blank-key', 'unset-base-url'])
async def test_an_unprovisioned_mimo_candidate_is_a_named_skip(
    tmp_path, costs, monkeypatch, base_url, api_key,
):
    if base_url is None:
        monkeypatch.delenv('MIMO_ANTHROPIC_BASE_URL', raising=False)
    else:
        monkeypatch.setenv('MIMO_ANTHROPIC_BASE_URL', base_url)
    monkeypatch.setenv('MIMO_API_KEY', api_key)
    rig = build_coordinator(
        tmp_path, costs,
        config=shadow_config(candidates=['mimo-v2.6-pro-endpoint']),
        resolve_candidate=get_config_by_name,
    )

    assert await _plan_exit(rig, make_task('7991')) == []
    assert _skip_reasons(rig) == ['no_credentials']


def _ended_events(rig: CoordinatorRig) -> list[dict]:
    return rig.events_of(EventType.shadow_cell_ended)


@pytest.mark.asyncio
async def test_a_raising_run_fails_the_cell_with_the_exception_class(tmp_path, costs):
    rig = build_coordinator(tmp_path, costs)
    rig.runner.script(ShadowShape.IMPLEMENTER, 'claude-sonnet-max', run_raises=RuntimeError('boom'))

    await _plan_exit(rig, make_task('5387'))
    await rig.coordinator.join()

    cell = _only_cell(rig)
    assert cell.state is _S.FAILED
    assert cell.reason == 'runner_raised:RuntimeError'
    assert cell.settled_at is None
    [ended] = _ended_events(rig)
    assert ended['data']['cell_id'] == cell.cell_id
    assert (ended['data']['state'], ended['data']['reason']) == ('failed', 'runner_raised:RuntimeError')
    assert len(rig.runner.ran) == 1


@pytest.mark.asyncio
async def test_a_raising_prepare_fails_the_cell_from_sampled(tmp_path, costs):
    rig = build_coordinator(tmp_path, costs)
    rig.runner.script(ShadowShape.IMPLEMENTER, 'claude-sonnet-max', prepare_raises=OSError('disk'))

    await _plan_exit(rig, make_task('5387'))
    await rig.coordinator.join()

    cell = _only_cell(rig)
    assert cell.state is _S.FAILED
    assert cell.reason == 'runner_raised:OSError'
    assert cell.worktree_path is None
    assert rig.runner.ran == []
    assert len(_ended_events(rig)) == 1


@pytest.mark.parametrize(
    'end,reason',
    [(RunEnd.USAGE_CAP, 'usage_cap'), (RunEnd.CREDITS_EXHAUSTED, 'credits_exhausted')],
)
@pytest.mark.asyncio
async def test_a_capped_run_is_cap_excluded_without_retry(tmp_path, costs, end, reason):
    rig = build_coordinator(tmp_path, costs, config=shadow_config(candidates=['glm-5.3-endpoint']))
    rig.runner.script(
        ShadowShape.IMPLEMENTER, 'glm-5.3-endpoint',
        outcome=CellRunOutcome(end=end, cost_usd=0.01, cost_credits=40.0),
    )

    await _plan_exit(rig, make_task('5387'))
    await rig.coordinator.join()

    cell = _only_cell(rig)
    assert cell.state is _S.CAP_EXCLUDED
    assert cell.reason == reason
    assert cell.cost_credits == 40.0
    assert len(rig.runner.ran) == 1
    [ended] = _ended_events(rig)
    assert (ended['data']['state'], ended['data']['reason']) == ('cap_excluded', reason)


@pytest.mark.asyncio
async def test_a_stuck_run_neither_extends_nor_breaks_the_failure_streak(tmp_path, costs):
    rig = build_coordinator(tmp_path, costs, config=shadow_config(failure_streak_pause=2))
    candidate = 'claude-sonnet-max'

    async def run_ending(task_id: str, **script) -> None:
        rig.runner.script(ShadowShape.IMPLEMENTER, candidate, **script)
        await _plan_exit(rig, make_task(task_id))
        await rig.coordinator.join()
        rig.clock.advance(timedelta(minutes=1))
        await rig.coordinator.expire(rig.clock.now())

    await run_ending('failed-1', run_raises=RuntimeError('runner broke'))
    await run_ending('stuck', outcome=CellRunOutcome(end=RunEnd.STUCK))

    assert rig.coordinator.storm_state().paused is False

    await run_ending('failed-2', run_raises=RuntimeError('runner broke'))

    assert [cell.state for cell in _cells(rig)].count(_S.CAP_EXCLUDED) == 1
    assert rig.coordinator.storm_state().paused is True


@pytest.mark.asyncio
async def test_a_login_absent_run_neither_extends_nor_breaks_the_failure_streak(tmp_path, costs):
    candidate = 'codex-gpt6.2-sol'
    rig = build_coordinator(
        tmp_path, costs, config=shadow_config(failure_streak_pause=2, candidates=[candidate]),
        candidates=_codex_block_candidates(),
    )

    async def run_ending(task_id: str, **script) -> None:
        rig.runner.script(ShadowShape.IMPLEMENTER, candidate, **script)
        await _plan_exit(rig, make_task(task_id))
        await rig.coordinator.join()
        rig.clock.advance(timedelta(minutes=1))
        await rig.coordinator.expire(rig.clock.now())

    await run_ending('failed-1', run_raises=RuntimeError('runner broke'))
    for task_id in ('login-absent-1', 'login-absent-2', 'login-absent-3'):
        await run_ending(task_id, outcome=CellRunOutcome(end=RunEnd.CHATGPT_LOGIN_ABSENT))

    assert rig.coordinator.storm_state().paused is False
    excluded = [cell for cell in _cells(rig) if cell.state is _S.CAP_EXCLUDED]
    assert sorted(cell.task_id for cell in excluded) == ['login-absent-1', 'login-absent-2', 'login-absent-3']
    assert {cell.reason for cell in excluded} == {'chatgpt_login_absent'}

    await run_ending('failed-2', run_raises=RuntimeError('runner broke'))

    assert rig.coordinator.storm_state().paused is True


@pytest.mark.asyncio
async def test_credits_exhaustion_holds_the_candidate_for_the_credit_window(tmp_path, costs):
    rig = build_coordinator(tmp_path, costs, config=shadow_config(candidates=['glm-5.3-endpoint']))
    rig.runner.script(
        ShadowShape.IMPLEMENTER, 'glm-5.3-endpoint',
        outcome=CellRunOutcome(end=RunEnd.CREDITS_EXHAUSTED),
    )
    await _plan_exit(rig, make_task('5387'))
    await rig.coordinator.join()
    rig.runner.scripts.clear()

    rig.clock.advance(CREDIT_WINDOW - timedelta(minutes=1))
    assert await _plan_exit(rig, make_task('5388')) == []
    assert _skip_reasons(rig) == ['credits_exhausted']

    rig.clock.advance(timedelta(minutes=2))
    opened = await _plan_exit(rig, make_task('5389'))
    await rig.coordinator.join()
    assert len(opened) == 1


@pytest.mark.asyncio
async def test_the_credit_hold_runs_from_when_the_allowance_ran_out_not_from_the_open(
    tmp_path, costs,
):
    rig = build_coordinator(tmp_path, costs, config=shadow_config(candidates=['glm-5.3-endpoint']))
    rig.runner.script(
        ShadowShape.IMPLEMENTER, 'glm-5.3-endpoint',
        outcome=CellRunOutcome(end=RunEnd.CREDITS_EXHAUSTED),
        before_return=lambda _request: rig.clock.advance(CREDIT_WINDOW + timedelta(hours=1)),
    )
    await _plan_exit(rig, make_task('5387'))
    await rig.coordinator.join()
    rig.runner.scripts.clear()

    rig.clock.advance(timedelta(minutes=1))

    assert await _plan_exit(rig, make_task('5388')) == []
    assert _skip_reasons(rig) == ['credits_exhausted']


@pytest.mark.asyncio
async def test_a_raising_resolver_is_an_unknown_candidate_skip_naming_the_error(
    tmp_path, costs, caplog,
):
    def exploding_resolver(name: str):
        raise RuntimeError(f'cannot resolve {name}')

    rig = build_coordinator(tmp_path, costs, resolve_candidate=exploding_resolver)

    with caplog.at_level(logging.ERROR, logger='orchestrator.shadow_eval'):
        assert await _plan_exit(rig, make_task('5387')) == []

    assert _cells(rig) == []
    [skip] = rig.events_of(EventType.shadow_cell_skipped)
    assert skip['data']['reason'] == 'unknown_candidate'
    assert skip['data']['resolver_error'] == 'RuntimeError'
    assert any(
        record.levelno == logging.ERROR and 'claude-sonnet-max' in record.getMessage()
        for record in caplog.records
    )


@pytest.mark.asyncio
async def test_a_clean_resolver_miss_names_no_resolver_error(tmp_path, costs):
    rig = build_coordinator(tmp_path, costs, config=shadow_config(candidates=['no-such-candidate']))

    await _plan_exit(rig, make_task('5387'))

    [skip] = rig.events_of(EventType.shadow_cell_skipped)
    assert 'resolver_error' not in skip['data']


@pytest.mark.asyncio
async def test_on_phase_never_raises_on_a_malformed_task(tmp_path, costs):
    rig = build_coordinator(tmp_path, costs)

    assert await _plan_exit(rig, {'title': 'no id at all'}) == []
    assert _cells(rig) == []


@pytest.mark.asyncio
async def test_shutdown_releases_a_running_cell_and_leaves_it_held(tmp_path, costs):
    rig = build_coordinator(tmp_path, costs)
    rig.runner.script(ShadowShape.IMPLEMENTER, 'claude-sonnet-max', block=asyncio.Event())

    await _plan_exit(rig, make_task('5387'))
    await wait_responsive(rig.runner.run_started.wait(), label='the shadow implementer run starts')
    assert _only_cell(rig).state is _S.RUNNING

    await asyncio.wait_for(rig.coordinator.aclose(), timeout=5)

    cell = _only_cell(rig)
    assert (cell.state, cell.run_id) == (_S.RUNNING, RUN_ID)
    assert _ended_events(rig) == []
    assert rig.runner.released_cell_ids() == [cell.cell_id]


# Three implementer-role arms, one block per sampled PLAN exit.
_SLATE = [
    metered_native_config().name,
    glm_subscription_config().name,
    minimax_metered_config().name,
]


def _block_rig(tmp_path, costs, *, names: list[str] | None = None, **kwargs) -> CoordinatorRig:
    return build_coordinator(
        tmp_path, costs, config=shadow_config(candidates=list(names or _SLATE)), **kwargs,
    )


def _skips(rig: CoordinatorRig) -> list[tuple[str, str]]:
    """Every skip as (candidate, reason), sorted."""
    return sorted(
        (row['data']['candidate'], row['data']['reason'])
        for row in rig.events_of(EventType.shadow_cell_skipped)
    )


def _seed_cell(
    rig: CoordinatorRig,
    *,
    task_id: str,
    candidate: str,
    state: ShadowCellState,
    cost_usd: float = 0.0,
    reason: str | None = None,
) -> None:
    """Store a metered implementer cell already in *state*, opened and ended now."""
    rig.store.insert_shadow_cell(_cell_row(
        rig, task_id=task_id, candidate=candidate, state=state, cost_usd=cost_usd, reason=reason,
    ))


def _cell_row(
    rig: CoordinatorRig,
    *,
    task_id: str,
    candidate: str,
    state: ShadowCellState,
    cost_usd: float = 0.0,
    reason: str | None = None,
) -> ShadowCell:
    """A metered implementer cell already in *state*, opened and ended now, not yet stored."""
    now = rig.clock.now()
    return ShadowCell(
        cell_id=f'seed-{task_id}-{candidate}',
        project_id=PROJECT_ID,
        task_id=task_id,
        shape=ShadowShape.IMPLEMENTER,
        candidate=candidate,
        incumbent=INCUMBENTS[ShadowShape.IMPLEMENTER],
        stratum=('df', 'feature', 'full'),
        base_sha='a' * 40,
        state=state,
        cost_basis=CostBasis.METERED,
        configured_model='sonnet',
        plan_source=PlanSource.PRODUCTION,
        reason=reason,
        cost_usd=cost_usd,
        run_id=RUN_ID,
        opened_at=now,
        running_at=now,
        run_ended_at=now,
        settle_deadline=now + timedelta(hours=168),
    )


def _over_the_psi_threshold() -> tuple[PsiAdmissionConfig, PsiSample]:
    gate = PsiAdmissionConfig(enabled=True, mem_full_avg10=10.0)
    sample = PsiSample(cpu_some10=0.0, mem_some10=0.0, mem_full10=95.0, io_some10=0.0, read_ok=True)
    return gate, sample


@pytest.mark.asyncio
async def test_a_sampled_task_opens_every_candidate_of_the_shape_as_one_block(tmp_path, costs):
    rig = _block_rig(tmp_path, costs)

    opened = await _plan_exit(rig, make_task('11756'))
    await rig.coordinator.join()

    cells = _cells(rig)
    assert sorted(opened) == sorted(cell.cell_id for cell in cells)
    assert sorted(cell.candidate for cell in cells) == sorted(_SLATE)
    assert {cell.shape for cell in cells} == {ShadowShape.IMPLEMENTER}
    assert rig.events_of(EventType.shadow_cell_skipped) == []


@pytest.mark.asyncio
async def test_a_block_is_decided_from_one_snapshot(tmp_path, costs):
    probes: list[None] = []
    host_reads: list[None] = []

    def isolation_probe() -> bool:
        probes.append(None)
        return True

    def read_host_sample() -> PsiSample:
        host_reads.append(None)
        return calm_sample()

    rig = _block_rig(
        tmp_path, costs,
        isolation_probe=isolation_probe,
        read_host_sample=read_host_sample,
        psi_config=PsiAdmissionConfig(enabled=True),
    )

    opened = await _plan_exit(rig, make_task('11756'))
    await rig.coordinator.join()

    assert len(opened) == len(_SLATE)
    assert (len(probes), len(host_reads)) == (1, 1)


@pytest.mark.asyncio
async def test_a_saturated_host_opens_no_arm_of_the_block(tmp_path, costs):
    gate, saturated = _over_the_psi_threshold()
    rig = _block_rig(tmp_path, costs, psi_config=gate)
    rig.host[0] = saturated

    opened = await _plan_exit(rig, make_task('11756'))
    await rig.coordinator.join()

    assert opened == []
    assert _cells(rig) == []
    assert _skips(rig) == sorted((name, 'host_saturated') for name in _SLATE)


@pytest.mark.asyncio
async def test_spend_at_the_daily_cap_refuses_the_whole_block(tmp_path, costs):
    rig = _block_rig(tmp_path, costs)
    _seed_cell(
        rig, task_id='another-task', candidate='claude-sonnet-max',
        state=_S.AWAITING_REFERENCE, cost_usd=rig.config.daily_budget_usd,
    )

    opened = await _plan_exit(rig, make_task('11756'))
    await rig.coordinator.join()

    assert opened == []
    assert [cell.task_id for cell in _cells(rig)] == ['another-task']
    assert _skips(rig) == sorted((name, 'budget_exhausted') for name in _SLATE)


@pytest.mark.asyncio
async def test_the_open_gate_counts_the_plan_basis_figure(tmp_path, costs):
    rig = _block_rig(
        tmp_path, costs, budget_spend=functools.partial(price_window, sheet=SHEET, rules=RULES),
    )
    cap = rig.config.daily_budget_usd
    row = _cell_row(
        rig, task_id='another-task', candidate='claude-sonnet-max',
        state=_S.AWAITING_REFERENCE, cost_usd=cap + 0.5,
    )
    result = write_roles_result(tmp_path / 'results', row, {
        'implementer': ('sonnet', cap, 'cli'), 'judge': ('sonnet', 0.5, 'cli'),
    })
    rig.store.insert_shadow_cell(dataclasses.replace(row, result_path=result))

    opened = await _plan_exit(rig, make_task('11756'))
    await rig.coordinator.join()

    assert len(opened) == len(_SLATE)
    assert _skips(rig) == []


@pytest.mark.asyncio
async def test_a_blank_credential_drops_only_its_own_arm(tmp_path, costs):
    blank = blank_token_endpoint_config()
    configs = {
        config.name: config
        for config in (metered_native_config(), glm_subscription_config(), blank)
    }
    rig = _block_rig(tmp_path, costs, candidates=configs)

    opened = await _plan_exit(rig, make_task('11756'))
    await rig.coordinator.join()

    assert len(opened) == 2
    assert sorted(cell.candidate for cell in _cells(rig)) == sorted(
        name for name in _SLATE if name != blank.name
    )
    assert _skips(rig) == [(blank.name, 'no_credentials')]


def _codex_block_candidates() -> dict[str, EvalConfig]:
    return {
        config.name: config
        for config in (codex_sol_candidate(), metered_native_config(), glm_subscription_config())
    }


@pytest.mark.asyncio
async def test_a_codex_arm_without_the_chatgpt_login_drops_only_its_own_arm(tmp_path, costs):
    candidates = _codex_block_candidates()
    login = CountingLoginProbe(present=False)
    rig = _block_rig(
        tmp_path, costs, names=list(candidates), candidates=candidates, chatgpt_login=login,
    )

    opened = await _plan_exit(rig, make_task('14423'))
    await rig.coordinator.join()

    assert len(opened) == 2
    assert sorted(cell.candidate for cell in _cells(rig)) == sorted(
        name for name in candidates if name != 'codex-gpt6.2-sol'
    )
    assert _skips(rig) == [('codex-gpt6.2-sol', 'no_credentials')]
    [skip] = rig.events_of(EventType.shadow_cell_skipped)
    assert skip['data'] == {
        'reason': 'no_credentials', 'shape': ShadowShape.IMPLEMENTER.value, 'candidate': 'codex-gpt6.2-sol',
    }
    assert login.reads == 1


@pytest.mark.asyncio
async def test_a_codex_arm_with_the_chatgpt_login_opens_beside_the_others(tmp_path, costs):
    candidates = _codex_block_candidates()
    login = CountingLoginProbe(present=True)
    rig = _block_rig(
        tmp_path, costs, names=list(candidates), candidates=candidates, chatgpt_login=login,
    )

    opened = await _plan_exit(rig, make_task('14423'))
    await rig.coordinator.join()

    assert len(opened) == 3
    assert sorted(cell.candidate for cell in _cells(rig)) == sorted(candidates)
    assert _skips(rig) == []
    assert login.reads == 1


@pytest.mark.asyncio
async def test_a_credits_exhausted_hold_drops_only_the_held_arm(tmp_path, costs):
    held = glm_subscription_config().name
    rig = _block_rig(tmp_path, costs)
    _seed_cell(
        rig, task_id='another-task', candidate=held,
        state=_S.CAP_EXCLUDED, reason='credits_exhausted',
    )
    rig.clock.advance(CREDIT_WINDOW - timedelta(minutes=1))

    opened = await _plan_exit(rig, make_task('11756'))
    await rig.coordinator.join()

    assert len(opened) == 2
    assert sorted(cell.candidate for cell in _cells(rig) if cell.task_id == '11756') == sorted(
        name for name in _SLATE if name != held
    )
    assert _skips(rig) == [(held, 'credits_exhausted')]


@pytest.mark.asyncio
async def test_re_entry_opens_nothing_new_even_for_a_candidate_added_since(tmp_path, costs):
    late = EvalConfig('late-joiner', 'claude', 'opus', 'high')
    configs = {
        config.name: config
        for config in (metered_native_config(), glm_subscription_config(), minimax_metered_config(), late)
    }
    rig = _block_rig(tmp_path, costs, candidates=configs)
    task = make_task('11756')

    first = await _plan_exit(rig, task)
    await rig.coordinator.join()
    rig.config.candidates.append(late.name)
    second = await _plan_exit(rig, task)
    await rig.coordinator.join()

    assert len(first) == len(_SLATE)
    assert second == []
    assert sorted(cell.candidate for cell in _cells(rig)) == sorted(_SLATE)
    assert _skips(rig) == sorted((name, 'already_open') for name in [*_SLATE, late.name])


@pytest.mark.asyncio
async def test_concurrent_exits_of_one_task_open_one_block(tmp_path, costs):
    # The probe runs inside each opener's snapshot. Without the lock both
    # snapshots are taken before any insert, and the unique-key backstop alone
    # would still produce the same already_open skips; the counts tell them apart.
    cells_at_snapshot: list[int] = []

    def isolation_probe() -> bool:
        cells_at_snapshot.append(len(_cells(rig)))
        return True

    rig = _block_rig(tmp_path, costs, isolation_probe=isolation_probe)
    release_runs = asyncio.Event()
    for name in _SLATE:
        rig.runner.script(ShadowShape.IMPLEMENTER, name, block=release_runs)
    task = make_task('11756')

    opened = await asyncio.gather(_plan_exit(rig, task), _plan_exit(rig, task))
    release_runs.set()
    await rig.coordinator.join()

    assert cells_at_snapshot == [0, len(_SLATE)]
    assert sorted(len(ids) for ids in opened) == [0, len(_SLATE)]
    assert sorted(cell.candidate for cell in _cells(rig)) == sorted(_SLATE)
    assert _skips(rig) == sorted((name, 'already_open') for name in _SLATE)


class _SecondInsertLocked(RunStore):
    """A store whose second shadow-cell insert fails as a busy database does."""

    def __init__(self, db_path: Path) -> None:
        super().__init__(db_path)
        self.inserts = 0

    def insert_shadow_cell(
        self, cell: ShadowCell, *, inputs: ShadowCellInputs | None = None,
    ) -> None:
        self.inserts += 1
        if self.inserts == 2:
            raise sqlite3.OperationalError('database is locked')
        super().insert_shadow_cell(cell, inputs=inputs)


@pytest.mark.asyncio
async def test_an_arm_inserted_before_a_failed_insert_is_still_announced_and_driven(
    tmp_path, costs,
):
    store = _SecondInsertLocked(tmp_path / 'runs.db')
    rig = _block_rig(tmp_path, costs, store=store)

    await _plan_exit(rig, make_task('11756'))
    await rig.coordinator.join()

    cell = _only_cell(rig)
    assert cell.candidate == _SLATE[0]
    assert cell.state is _S.AWAITING_REFERENCE
    assert [request.cell.cell_id for request in rig.runner.prepared] == [cell.cell_id]
    assert [row['data']['cell_id'] for row in rig.events_of(EventType.shadow_cell_opened)] == [
        cell.cell_id,
    ]


@pytest.mark.asyncio
async def test_concurrent_exits_of_different_tasks_each_open_their_whole_block(tmp_path, costs):
    rig = _block_rig(tmp_path, costs)
    release_runs = asyncio.Event()
    for name in _SLATE:
        rig.runner.script(ShadowShape.IMPLEMENTER, name, block=release_runs)

    opened = await asyncio.gather(
        _plan_exit(rig, make_task('11756')), _plan_exit(rig, make_task('11757')),
    )
    release_runs.set()
    await rig.coordinator.join()

    assert [len(ids) for ids in opened] == [len(_SLATE), len(_SLATE)]
    assert sorted((cell.task_id, cell.candidate) for cell in _cells(rig)) == sorted(
        (task_id, name) for task_id in ('11756', '11757') for name in _SLATE
    )
    assert rig.events_of(EventType.shadow_cell_skipped) == []


@pytest.mark.parametrize(
    'script',
    [
        {},
        {'run_raises': RuntimeError('boom')},
        {'outcome': CellRunOutcome(end=RunEnd.USAGE_CAP)},
    ],
    ids=['completed', 'run-raised', 'capped'],
)
@pytest.mark.asyncio
async def test_a_prepared_worktree_is_released_once_whatever_the_run_did(tmp_path, costs, script):
    rig = build_coordinator(tmp_path, costs)
    rig.runner.script(ShadowShape.IMPLEMENTER, 'claude-sonnet-max', **script)

    await _plan_exit(rig, make_task('5387'))
    await rig.coordinator.join()

    cell = _only_cell(rig)
    assert rig.runner.released == [(rig.runner.prepared[0], cell.worktree_path)]


@pytest.mark.asyncio
async def test_a_worktree_whose_cell_was_lost_is_still_released(tmp_path, costs):
    rig = build_coordinator(tmp_path, costs)

    def another_writer_wins(request):
        rig.store.advance_shadow_cell(
            request.cell.cell_id,
            expected=_S.SAMPLED,
            change=CellChange(_S.FAILED, rig.clock.now(), reason='lost_to_restarts'),
        )

    rig.runner.script(
        ShadowShape.IMPLEMENTER, 'claude-sonnet-max', after_prepare=another_writer_wins,
    )

    await _plan_exit(rig, make_task('5387'))
    await rig.coordinator.join()

    cell = _only_cell(rig)
    assert (cell.state, cell.reason) == (_S.FAILED, 'lost_to_restarts')
    assert rig.runner.ran == []
    assert rig.runner.released_cell_ids() == [cell.cell_id]


@pytest.mark.asyncio
async def test_a_raising_prepare_has_nothing_to_release(tmp_path, costs):
    rig = build_coordinator(tmp_path, costs)
    rig.runner.script(ShadowShape.IMPLEMENTER, 'claude-sonnet-max', prepare_raises=OSError('disk'))

    await _plan_exit(rig, make_task('5387'))
    await rig.coordinator.join()

    assert rig.runner.released == []


@pytest.mark.asyncio
async def test_a_raising_release_leaves_the_cell_outcome_standing(tmp_path, costs, caplog):
    rig = build_coordinator(tmp_path, costs)
    rig.runner.script(
        ShadowShape.IMPLEMENTER, 'claude-sonnet-max', release_raises=OSError('busy'),
    )

    with caplog.at_level(logging.WARNING, logger='orchestrator.shadow_eval'):
        await _plan_exit(rig, make_task('5387'))
        await rig.coordinator.join()

    assert _only_cell(rig).state is _S.AWAITING_REFERENCE
    assert any('releasing' in record.getMessage() for record in caplog.records)


@pytest.mark.asyncio
async def test_should_open_is_repeatable_and_writes_nothing(tmp_path, costs):
    rig = _block_rig(tmp_path, costs)
    task = make_task('5387')

    first = await rig.coordinator.should_open(task, ShadowShape.IMPLEMENTER)
    second = await rig.coordinator.should_open(task, ShadowShape.IMPLEMENTER)

    assert first == second
    assert first.open is True
    assert _cells(rig) == []
    assert rig.events_of(EventType.shadow_cell_skipped) == []
    assert rig.events_of(EventType.shadow_cell_opened) == []


def test_the_constructor_refuses_a_missing_incumbent(tmp_path):
    incumbents = {s: n for s, n in INCUMBENTS.items() if s is not ShadowShape.END_TO_END}
    with pytest.raises(ValueError, match='end-to-end'):
        ShadowCoordinator(
            shadow_config(), _deps_only(tmp_path), project_id=PROJECT_ID, run_id=RUN_ID,
            incumbents=incumbents,
        )


def test_the_constructor_refuses_an_unknown_project(tmp_path):
    with pytest.raises(ValueError, match='no-such-project'):
        ShadowCoordinator(
            shadow_config(), _deps_only(tmp_path), project_id='no-such-project',
            run_id=RUN_ID, incumbents=INCUMBENTS,
        )


def _deps_only(tmp_path: Path) -> ShadowCoordinatorDeps:
    db_path = tmp_path / 'runs.db'
    return ShadowCoordinatorDeps(
        store=RunStore(db_path),
        events=EventStore(db_path, RUN_ID),
        costs=CostStore(db_path),
        runner=FakeRunner(tmp_path),
        escalate=RecordingEscalator(),
        clock=FakeClock().now,
        isolation=lambda: True,
        read_host_sample=calm_sample,
        psi_config=PsiAdmissionConfig(),
        read_task=FakeTaskReader(),
        read_production_plan=FakePlanReader(),
        budget_spend=lambda cells: BudgetSpend.all_at_list(cells, 'deps-only rig: no price sheet'),
        chatgpt_login=lambda: True,
    )


_CANDIDATE_PLAN = {
    'steps': [{'id': 'step-1', 'type': 'test'}, {'id': 'step-2', 'type': 'impl'}],
    'files': ['orchestrator/src/orchestrator/shadow_eval.py'],
}


_ARCHITECT_CANDIDATE = architect_role_config().name


def _consequence_rig(tmp_path, costs, *, shapes=(ShadowShape.ARCHITECT_CONSEQUENCE,)) -> CoordinatorRig:
    return build_coordinator(
        tmp_path, costs,
        config=shadow_config(shapes=list(shapes), candidates=[_ARCHITECT_CANDIDATE]),
    )


def _script_leg_one(rig: CoordinatorRig, **metrics) -> None:
    rig.runner.script(
        ShadowShape.ARCHITECT, _ARCHITECT_CANDIDATE,
        outcome=completed(plan=metrics.pop('plan', None), **metrics),
    )


async def _plan_entry(rig: CoordinatorRig, task: dict) -> list[str]:
    opened = await rig.coordinator.on_phase(task, WorkflowState.PLAN, entering=True)
    await rig.coordinator.join()
    return opened


def _of_shape(rig: CoordinatorRig, shape: ShadowShape) -> list[ShadowCell]:
    return [cell for cell in _cells(rig) if cell.shape is shape]


@pytest.mark.asyncio
async def test_plan_entry_opens_the_architect_leg_one_cell(tmp_path, costs):
    rig = _consequence_rig(tmp_path, costs)

    opened = await _plan_entry(rig, make_task('5387'))

    [leg_one] = _cells(rig)
    assert opened == [leg_one.cell_id]
    assert leg_one.shape is ShadowShape.ARCHITECT
    assert leg_one.plan_source is None
    assert leg_one.incumbent == INCUMBENTS[ShadowShape.ARCHITECT]


@pytest.mark.asyncio
async def test_a_declined_leg_one_opens_no_leg_two_and_records_the_decline(tmp_path, costs):
    rig = _consequence_rig(tmp_path, costs)
    _script_leg_one(rig, terminal_kind='already_done', plan_steps=0)

    [leg_one_id] = await _plan_entry(rig, make_task('5387'))

    assert _of_shape(rig, ShadowShape.ARCHITECT_CONSEQUENCE) == []
    assert [cell for cell in _cells(rig) if cell.parent_cell_id == leg_one_id] == []
    leg_one = rig.store.get_shadow_cell(leg_one_id)
    assert leg_one is not None
    assert leg_one.state is _S.AWAITING_REFERENCE

    landed_sha = 'f' * 40
    await rig.coordinator.on_merge_finalized(
        {'task_id': '5387', 'request_id': 'req-5387', 'branch': 'task/5387',
         'state': 'done', 'merge_sha': landed_sha},
    )

    leg_one = rig.store.get_shadow_cell(leg_one_id)
    assert leg_one is not None
    assert (leg_one.state, leg_one.reference_kind, leg_one.reference_sha) == (
        _S.SETTLED, ReferenceKind.LANDED, landed_sha,
    )
    [request] = rig.runner.ran
    outcome = rig.runner.scripts[(ShadowShape.ARCHITECT, _ARCHITECT_CANDIDATE)].outcome
    assert outcome is not None and outcome.metrics is not None
    score = score_architect_cell(outcome.metrics, ShadowReference.landed(landed_sha), None)
    assert score.terminal_kind == 'already_done'
    assert request.cell.cell_id == leg_one_id


@pytest.mark.asyncio
async def test_a_plan_then_decline_is_a_decline(tmp_path, costs):
    rig = _consequence_rig(tmp_path, costs)
    _script_leg_one(rig, terminal_kind='already_done', plan_steps=6, plan=_CANDIDATE_PLAN)

    await _plan_entry(rig, make_task('5387'))

    assert _of_shape(rig, ShadowShape.ARCHITECT_CONSEQUENCE) == []


@pytest.mark.asyncio
async def test_a_planned_leg_one_opens_leg_two_on_the_candidate_plan(tmp_path, costs):
    rig = _consequence_rig(tmp_path, costs)
    _script_leg_one(rig, terminal_kind='planned', plan_steps=3, plan=_CANDIDATE_PLAN)

    [leg_one_id] = await _plan_entry(rig, make_task('5387'))

    [leg_two] = _of_shape(rig, ShadowShape.ARCHITECT_CONSEQUENCE)
    leg_one = rig.store.get_shadow_cell(leg_one_id)
    assert leg_one is not None
    assert leg_two.parent_cell_id == leg_one_id
    assert leg_two.plan_source is PlanSource.CANDIDATE
    assert leg_two.base_sha == leg_one.base_sha
    assert leg_two.incumbent == INCUMBENTS[ShadowShape.ARCHITECT_CONSEQUENCE]
    assert leg_two.state is _S.AWAITING_REFERENCE
    [leg_two_request] = [
        request for request in rig.runner.ran
        if request.cell.shape is ShadowShape.ARCHITECT_CONSEQUENCE
    ]
    assert leg_two_request.plan == _CANDIDATE_PLAN


def _subscription_architect() -> EvalConfig:
    architect = dataclasses.replace(
        glm_subscription_config(), name='glm-architect-endpoint', role=RoleUnderTest.ARCHITECT,
    )
    assert cost_basis_of(architect) is CostBasis.SUBSCRIPTION
    return architect


def _planned_subscription_architect_rig(
    tmp_path, costs, candidates: dict[str, EvalConfig], **kwargs,
) -> CoordinatorRig:
    architect = _subscription_architect()
    rig = build_coordinator(
        tmp_path, costs,
        config=shadow_config(shapes=[ShadowShape.ARCHITECT_CONSEQUENCE], candidates=[architect.name]),
        candidates=candidates,
        **kwargs,
    )
    rig.runner.script(
        ShadowShape.ARCHITECT, architect.name,
        outcome=completed(plan=_CANDIDATE_PLAN, terminal_kind='planned', plan_steps=3),
    )
    return rig


@pytest.mark.asyncio
async def test_a_subscription_architect_opens_leg_two_on_the_incumbents_basis(tmp_path, costs):
    architect, incumbent = _subscription_architect(), incumbent_implementer_config()
    windows: list[set[str]] = []

    def recording_pricer(cells) -> BudgetSpend:
        windows.append({cell.cell_id for cell in cells})
        return BudgetSpend.all_at_list(cells, 'recording pricer: no price sheet')

    rig = _planned_subscription_architect_rig(
        tmp_path, costs, {architect.name: architect, incumbent.name: incumbent},
        budget_spend=recording_pricer,
    )

    [leg_one_id] = await _plan_entry(rig, make_task('5387'))

    leg_one = rig.store.get_shadow_cell(leg_one_id)
    assert leg_one is not None
    assert leg_one.cost_basis is CostBasis.SUBSCRIPTION
    [leg_two] = _of_shape(rig, ShadowShape.ARCHITECT_CONSEQUENCE)
    assert (leg_two.parent_cell_id, leg_two.candidate, leg_two.configured_model) == (
        leg_one_id, architect.name, architect.model,
    )
    assert leg_two.cost_basis is cost_basis_of(incumbent) is CostBasis.METERED

    windows.clear()
    await _plan_entry(rig, make_task('5388'))

    assert any({leg_one_id, leg_two.cell_id} <= window for window in windows), windows


@pytest.mark.asyncio
async def test_an_unresolvable_incumbent_opens_no_leg_two_and_says_so(tmp_path, costs):
    architect = _subscription_architect()
    rig = _planned_subscription_architect_rig(tmp_path, costs, {architect.name: architect})

    await _plan_entry(rig, make_task('5387'))

    assert _of_shape(rig, ShadowShape.ARCHITECT_CONSEQUENCE) == []
    assert _skip_rows(rig, 'shape', 'candidate', 'reason', 'incumbent') == [
        ('architect-consequence', architect.name, 'unknown_candidate', 'implementer-opus-xhigh-control'),
    ]


@pytest.mark.asyncio
async def test_an_incumbent_of_another_role_is_a_role_not_admitted_skip_naming_that_role(
    tmp_path, costs,
):
    architect = _subscription_architect()
    mis_roled = dataclasses.replace(incumbent_implementer_config(), role=RoleUnderTest.ARCHITECT)
    rig = _planned_subscription_architect_rig(
        tmp_path, costs, {architect.name: architect, mis_roled.name: mis_roled},
    )

    await _plan_entry(rig, make_task('5387'))

    assert _of_shape(rig, ShadowShape.ARCHITECT_CONSEQUENCE) == []
    assert _skip_rows(rig, 'shape', 'candidate', 'reason', 'incumbent', 'incumbent_role') == [
        ('architect-consequence', architect.name, 'role_not_admitted', mis_roled.name, 'architect'),
    ]


@pytest.mark.asyncio
async def test_a_raising_incumbent_resolver_is_an_unknown_candidate_skip_naming_its_error(
    tmp_path, costs, caplog,
):
    architect = _subscription_architect()

    def resolve(name: str) -> EvalConfig | None:
        if name == architect.name:
            return architect
        raise RuntimeError('resolver exploded')

    rig = _planned_subscription_architect_rig(
        tmp_path, costs, {architect.name: architect}, resolve_candidate=resolve,
    )

    with caplog.at_level(logging.ERROR, logger='orchestrator.shadow_eval'):
        await _plan_entry(rig, make_task('5387'))

    assert _of_shape(rig, ShadowShape.ARCHITECT_CONSEQUENCE) == []
    assert _skip_rows(rig, 'shape', 'candidate', 'reason', 'incumbent', 'resolver_error') == [
        ('architect-consequence', architect.name, 'unknown_candidate',
         'implementer-opus-xhigh-control', 'RuntimeError'),
    ]
    assert 'resolving the incumbent implementer' in caplog.text


@pytest.mark.asyncio
async def test_without_the_consequence_shape_a_planned_leg_opens_no_leg_two(tmp_path, costs):
    rig = _consequence_rig(tmp_path, costs, shapes=(ShadowShape.ARCHITECT,))
    _script_leg_one(rig, terminal_kind='planned', plan_steps=3, plan=_CANDIDATE_PLAN)

    await _plan_entry(rig, make_task('5387'))

    assert [cell.shape for cell in _cells(rig)] == [ShadowShape.ARCHITECT]


@pytest.mark.asyncio
async def test_shutdown_during_the_leg_two_open_leaves_leg_two_held(tmp_path, costs, monkeypatch):
    rig = _consequence_rig(tmp_path, costs)
    _script_leg_one(rig, terminal_kind='planned', plan_steps=3, plan=_CANDIDATE_PLAN)
    loop = asyncio.get_running_loop()
    announcing_leg_two = asyncio.Event()
    let_announce_finish = threading.Event()
    emit = rig.events.emit

    def held_leg_two_announcement(event_type, **kwargs):
        if (
            event_type is EventType.shadow_cell_opened
            and kwargs['data']['shape'] == ShadowShape.ARCHITECT_CONSEQUENCE.value
        ):
            loop.call_soon_threadsafe(announcing_leg_two.set)
            let_announce_finish.wait(timeout=30)
        return emit(event_type, **kwargs)

    monkeypatch.setattr(rig.events, 'emit', held_leg_two_announcement)

    try:
        await rig.coordinator.on_phase(make_task('5387'), WorkflowState.PLAN, entering=True)
        await wait_responsive(announcing_leg_two.wait(), label='leg 2 is being announced')
        await asyncio.wait_for(rig.coordinator.aclose(), timeout=5)
    finally:
        let_announce_finish.set()

    [leg_two] = _of_shape(rig, ShadowShape.ARCHITECT_CONSEQUENCE)
    assert [request.cell.shape for request in rig.runner.prepared] == [ShadowShape.ARCHITECT]
    assert (leg_two.state, leg_two.run_id) == (_S.SAMPLED, RUN_ID)


def _mixed_role_rig(tmp_path, costs, *extra: str) -> CoordinatorRig:
    return build_coordinator(tmp_path, costs, config=shadow_config(
        shapes=[ShadowShape.IMPLEMENTER, ShadowShape.ARCHITECT],
        candidates=['claude-sonnet-max', _ARCHITECT_CANDIDATE, *extra],
    ))


def _shape_candidate_pairs(cells: list[ShadowCell]) -> list[tuple[ShadowShape, str]]:
    return [(cell.shape, cell.candidate) for cell in cells]


def _skip_rows(rig: CoordinatorRig, *keys: str) -> list[tuple[str, ...]]:
    return [
        tuple(row['data'][key] for key in keys) for row in rig.events_of(EventType.shadow_cell_skipped)
    ]


@pytest.mark.asyncio
async def test_plan_entry_opens_an_architect_cell_only_for_the_architect_role_candidate(
    tmp_path, costs,
):
    rig = _mixed_role_rig(tmp_path, costs)

    opened = await _plan_entry(rig, make_task('5390'))

    [cell] = _cells(rig)
    assert opened == [cell.cell_id]
    assert _shape_candidate_pairs([cell]) == [(ShadowShape.ARCHITECT, _ARCHITECT_CANDIDATE)]
    assert _skip_rows(rig, 'shape', 'candidate', 'reason', 'role') == [
        ('architect', 'claude-sonnet-max', 'role_not_admitted', 'implementer'),
    ]


@pytest.mark.asyncio
async def test_planning_done_opens_an_implementer_cell_only_for_the_implementer_role_candidate(
    tmp_path, costs,
):
    rig = _mixed_role_rig(tmp_path, costs)

    opened = await _plan_exit(rig, make_task('5390'))
    await rig.coordinator.join()

    [cell] = _cells(rig)
    assert opened == [cell.cell_id]
    assert _shape_candidate_pairs([cell]) == [(ShadowShape.IMPLEMENTER, 'claude-sonnet-max')]
    assert _skip_rows(rig, 'shape', 'candidate', 'reason', 'role') == [
        ('implementer', _ARCHITECT_CANDIDATE, 'role_not_admitted', 'architect'),
    ]


@pytest.mark.asyncio
async def test_a_mis_roled_configured_name_is_a_role_not_admitted_skip_once_per_block(
    tmp_path, costs,
):
    implementer = metered_native_config().name
    rig = build_coordinator(tmp_path, costs, config=shadow_config(
        shapes=[ShadowShape.ARCHITECT], candidates=[implementer, _ARCHITECT_CANDIDATE],
    ))

    def skips_naming_the_implementer() -> list[dict]:
        return [
            row['data'] for row in rig.events_of(EventType.shadow_cell_skipped)
            if row['data']['candidate'] == implementer
        ]

    await _plan_entry(rig, make_task('14534'))

    [skip] = skips_naming_the_implementer()
    assert (skip['shape'], skip['reason'], skip['role']) == (
        'architect', 'role_not_admitted', 'implementer',
    )
    assert _shape_candidate_pairs(_cells(rig)) == [(ShadowShape.ARCHITECT, _ARCHITECT_CANDIDATE)]

    await _plan_entry(rig, make_task('14535'))

    assert len(skips_naming_the_implementer()) == 2


@pytest.mark.asyncio
async def test_an_unknown_candidate_is_still_named_for_each_shape_tried(tmp_path, costs):
    rig = _mixed_role_rig(tmp_path, costs, 'no-such-candidate')

    await _plan_entry(rig, make_task('5390'))
    await _plan_exit(rig, make_task('5390'))
    await rig.coordinator.join()

    assert sorted(_skip_rows(rig, 'shape', 'candidate', 'reason')) == [
        ('architect', 'claude-sonnet-max', 'role_not_admitted'),
        ('architect', 'no-such-candidate', 'unknown_candidate'),
        ('implementer', _ARCHITECT_CANDIDATE, 'role_not_admitted'),
        ('implementer', 'no-such-candidate', 'unknown_candidate'),
    ]
    assert sorted(_shape_candidate_pairs(_cells(rig))) == sorted([
        (ShadowShape.ARCHITECT, _ARCHITECT_CANDIDATE),
        (ShadowShape.IMPLEMENTER, 'claude-sonnet-max'),
    ])


@pytest.mark.asyncio
async def test_leg_two_inherits_leg_ones_sampling_below_full_rate(tmp_path, costs):
    # Leg 1 is sampled in at rate 1.0; the rate then drops to 0.0 while leg 1
    # runs, so a leg 2 drawn afresh would be sampled out. It inherits leg 1's draw.
    rig = build_coordinator(tmp_path, costs, config=shadow_config(
        shapes=[ShadowShape.ARCHITECT_CONSEQUENCE],
        candidates=[_ARCHITECT_CANDIDATE],
        sample_rate=1.0,
    ))

    def drop_the_rate(_request) -> None:
        rig.config.sample_rate = 0.0

    rig.runner.script(
        ShadowShape.ARCHITECT, _ARCHITECT_CANDIDATE,
        outcome=completed(plan=_CANDIDATE_PLAN, terminal_kind='planned', plan_steps=3),
        after_prepare=drop_the_rate,
    )

    [leg_one_id] = await _plan_entry(rig, make_task('5390'))

    [leg_two] = _of_shape(rig, ShadowShape.ARCHITECT_CONSEQUENCE)
    assert leg_two.parent_cell_id == leg_one_id
    assert [
        row for row in rig.events_of(EventType.shadow_cell_skipped)
        if row['data']['shape'] == ShadowShape.ARCHITECT_CONSEQUENCE.value
    ] == []


def _end_to_end_rig(
    tmp_path, costs, *, candidates: list[str], listed: list[str],
    configs: dict | None = None, isolation_probe=None,
) -> CoordinatorRig:
    return build_coordinator(
        tmp_path, costs,
        config=shadow_config(
            shapes=[ShadowShape.END_TO_END], candidates=candidates, end_to_end_candidates=listed,
        ),
        candidates=configs,
        isolation_probe=isolation_probe,
    )


@pytest.mark.asyncio
async def test_plan_entry_opens_an_end_to_end_cell_only_for_a_listed_candidate(tmp_path, costs):
    listed, unlisted = 'claude-sonnet-max', 'glm-5.3-endpoint'
    rig = _end_to_end_rig(tmp_path, costs, candidates=[listed, unlisted], listed=[listed])

    opened = await _plan_entry(rig, make_task('5391'))

    cell = _only_cell(rig)
    assert opened == [cell.cell_id]
    assert (cell.shape, cell.candidate, cell.plan_source) == (ShadowShape.END_TO_END, listed, None)
    assert cell.incumbent == INCUMBENTS[ShadowShape.END_TO_END]
    [request] = rig.runner.prepared
    assert request.plan is None
    skipped = rig.events_of(EventType.shadow_cell_skipped)
    assert [
        (row['data']['reason'], row['data']['shape'], row['data']['candidate']) for row in skipped
    ] == [('shape_disabled', 'end-to-end', unlisted)]


@pytest.mark.asyncio
async def test_implementer_and_architect_role_candidates_each_open_an_end_to_end_cell(
    tmp_path, costs,
):
    both = ['claude-sonnet-max', _ARCHITECT_CANDIDATE]
    rig = _end_to_end_rig(tmp_path, costs, candidates=both, listed=both)

    await _plan_entry(rig, make_task('5391'))

    assert sorted(_shape_candidate_pairs(_cells(rig))) == sorted(
        (ShadowShape.END_TO_END, name) for name in both
    )


@pytest.mark.asyncio
@pytest.mark.parametrize(('listed', 'skip'), [
    (True, ('end-to-end', 'judge-sonnet-high', 'role_not_admitted')),
    (False, ('end-to-end', 'judge-sonnet-high', 'shape_disabled')),
], ids=['listed-for-end-to-end', 'shared-list-only'])
async def test_a_judge_role_candidate_opens_no_end_to_end_cell_and_its_skip_names_why(
    tmp_path, costs, listed: bool, skip: tuple[str, str, str],
):
    judge = EvalConfig('judge-sonnet-high', 'claude', 'sonnet', 'high', role=RoleUnderTest.JUDGE)
    rig = _end_to_end_rig(
        tmp_path, costs, candidates=[judge.name], listed=[judge.name] if listed else [],
        configs={judge.name: judge},
    )

    assert await _plan_entry(rig, make_task('5391')) == []

    assert _cells(rig) == []
    assert rig.runner.prepared == []
    assert _skip_rows(rig, 'shape', 'candidate', 'reason') == [skip]


@pytest.mark.asyncio
async def test_an_unlisted_end_to_end_candidate_is_refused_before_the_isolation_probe_runs(
    tmp_path, costs,
):
    probes: list[None] = []

    def isolation_probe() -> bool:
        probes.append(None)
        return True

    listed, unlisted = 'claude-sonnet-max', 'glm-5.3-endpoint'
    rig = _end_to_end_rig(
        tmp_path, costs, candidates=[listed, unlisted], listed=[listed],
        isolation_probe=isolation_probe,
    )

    await _plan_entry(rig, make_task('5391'))

    assert len(probes) == 1
    assert [
        (row['data']['reason'], row['data']['candidate'])
        for row in rig.events_of(EventType.shadow_cell_skipped)
    ] == [('shape_disabled', unlisted)]


@pytest.mark.asyncio
async def test_the_plan_to_execute_edge_opens_no_end_to_end_cell(tmp_path, costs):
    rig = _end_to_end_rig(
        tmp_path, costs, candidates=['claude-sonnet-max'], listed=['claude-sonnet-max'],
    )

    assert await _plan_exit(rig, make_task('5391')) == []
    await rig.coordinator.join()

    assert _cells(rig) == []
    assert rig.events_of(EventType.shadow_cell_skipped) == []
