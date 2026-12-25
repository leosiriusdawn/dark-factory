"""Seeds the multi-shape store the shadow-report golden fixtures are rendered from.

Every cell_id and task_id is explicit and every timestamp derives from
``OPENED_AT``, so the rendered golden depends neither on test order nor on
``_shadow_report_seed``'s id counter. Everything is written through the same
public seed helpers the other shadow-report tests use. A module rather than
``conftest.py`` for the reason ``_briefing_helpers.py`` gives.
"""

from __future__ import annotations

from collections.abc import Mapping
from datetime import timedelta
from pathlib import Path
from typing import Any

import _shadow_all_in_seed as all_in_seed
from _shadow_judge_seed import seat, write_judgement
from _shadow_report_seed import (
    BLOCKED_REVIEW_METRICS,
    LOST_TO_RESTARTS,
    OPENED_AT,
    PROJECT_ID,
    UNREVIEWED_METRICS,
    SeededProject,
    seed_architect_cell,
    seed_cell,
    seed_production_cost,
    seed_scored_cell,
    seed_tipped_cell,
)

from orchestrator.evals import configs
from orchestrator.evals.shadow_all_in import AllInPricing
from orchestrator.evals.shadow_judge_records import JudgeName, Side, swap_sampled
from orchestrator.event_store import EventStore, EventType, ShadowSkipReason
from orchestrator.run_store import ShadowCell
from orchestrator.shadow_run_contract import CellEndReason
from orchestrator.shadow_types import (
    CostBasis,
    PlanSource,
    ShadowCellState,
    ShadowShape,
    ShadowSubject,
)

CONTROL = 'implementer-opus-xhigh-control'
METERED = 'kimi-k2-endpoint'
SUBSCRIPTION = 'glm-5.3-endpoint'
ONE_STEP = f'{SUBSCRIPTION}@one-step'
FABLE = 'architect-fable52-max'
OPUS = 'architect-opus-max'
N_MIN = 3
PHASE_SHAPES = tuple(shape for shape in ShadowShape if shape.subject is ShadowSubject.PHASE)

_DF = ('df', 'feature', 'full')
_REIFY = ('reify', 'bugfix', 'scoped')
_IMPLEMENTER_TASKS = ('9101', '9102', '9103', '9104')
_STRATUM = {'9101': _DF, '9102': _DF, '9103': _DF, '9104': _REIFY}
_AFTER_OPEN = OPENED_AT + timedelta(hours=1)
_TIMED = {'active_secs': 900.0, 'waited_secs': 300.0, 'iterations': 3, 'plan_steps': 2}
_FAILING = {'tests_pass': False}

GOLDEN_PRICING = AllInPricing(
    sheet=all_in_seed.SHEET, rules=all_in_seed.RULES, path=Path('/sheets/eval-price-sheet.yaml'),
)
"""A test-local price sheet, so the golden shows the all-in section on both bases."""


def _spend(
    candidate: str, roles: Mapping[str, tuple[str, float, str]], verify_wall_secs: float,
) -> dict[str, Any]:
    """What an implementer cell records for the all-in section: role usage, dispatched models, verify time.

    Built by ``_shadow_all_in_seed.arm_metrics``, the one builder of those fields,
    for an arm that passes; its active time is ``_TIMED``'s, which the call sites
    merge in beside it.
    """
    arm = all_in_seed.SeededArm(
        candidate, roles, verify_wall_secs=verify_wall_secs,
        active_secs=_TIMED['active_secs'], not_usable=frozenset(),
    )
    return all_in_seed.arm_metrics(arm, task_id='')


_CONTROL_SPEND = _spend(
    CONTROL,
    {'implementer': ('opus', 3.0, 'cli'), 'debugger': ('opus', 0.5, 'cli'), 'reviewer': ('opus', 1.0, 'cli')},
    1800.0,
)
_METERED_SPEND = _spend(
    METERED,
    {
        'implementer': (configs.DEEPSEEK_MODEL, 1.5, 'price_table'),
        'debugger': (configs.DEEPSEEK_MODEL, 0.5, 'price_table'),
        'reviewer': ('opus', 1.0, 'cli'),
    },
    2400.0,
)
_SUBSCRIPTION_SPEND = _spend(
    SUBSCRIPTION,
    {
        'implementer': (configs.GLM_MODEL, 0.3, 'price_table'),
        'debugger': (configs.GLM_MODEL, 0.1, 'price_table'),
        'reviewer': ('opus', 0.1, 'cli'),
    },
    1200.0,
)


async def seed_golden_store(project: SeededProject) -> None:
    """The implementer, architect, consequence and end-to-end cells, judgements, a skip and production spend."""
    _seed_implementer(project)
    _seed_consequence(project)
    _seed_end_to_end(project)
    for task in (*_IMPLEMENTER_TASKS, '9201', '9202', '9203', '9204', '9301', '9302'):
        await seed_production_cost(project.db_path, PROJECT_ID, task, 5.0, _AFTER_OPEN)


def _implementer(project: SeededProject, cell_id: str, candidate: str, task: str, **fields: Any) -> ShadowCell:
    return seed_tipped_cell(
        project, cell_id=cell_id, candidate=candidate, task_id=task, stratum=_STRATUM[task], **fields,
    )


def _seed_implementer(project: SeededProject) -> None:
    """The control, a metered candidate, a subscription candidate and its one-step variant over four blocks."""
    controls = {
        task: _implementer(
            project, f'ctl-{task}', CONTROL, task, cost_usd=4.0, metrics={**_TIMED, **_CONTROL_SPEND},
        )
        for task in _IMPLEMENTER_TASKS
    }
    for task in _IMPLEMENTER_TASKS:
        metrics = {
            **_TIMED, **_METERED_SPEND, 'active_secs': 600.0, **(_FAILING if task == '9103' else {}),
        }
        # The metered line's re-run has measured abandoned spend; the one-step line's lost cell has none.
        rerun = {'attempts': 2, 'abandoned_cost_usd': 0.4, 'abandoned_cost_credits': 0.0} if task == '9104' else {}
        cell = _implementer(project, f'met-{task}', METERED, task, cost_usd=2.5, metrics=metrics, **rerun)
        if task in ('9101', '9102'):
            _judge(cell, controls[task])
    subscribed = {'cost_basis': CostBasis.SUBSCRIPTION, 'cost_usd': 0.5, 'cost_credits': 3.0}
    for task in ('9101', '9102'):
        _implementer(
            project, f'sub-{task}', SUBSCRIPTION, task, metrics={**_TIMED, **_SUBSCRIPTION_SPEND}, **subscribed,
        )
    seed_cell(
        project.store, cell_id='sub-9103', candidate=SUBSCRIPTION, task_id='9103',
        stratum=_DF, cost_basis=CostBasis.SUBSCRIPTION, state=ShadowCellState.CAP_EXCLUDED,
        reason=CellEndReason.STUCK.value,
    )
    _implementer(project, 'sub-9104', SUBSCRIPTION, '9104', metrics=UNREVIEWED_METRICS, **subscribed)
    _implementer(project, 'one-9101', ONE_STEP, '9101', metrics={**_TIMED, **_SUBSCRIPTION_SPEND}, **subscribed)
    seed_cell(
        project.store, cell_id='one-9102', candidate=ONE_STEP, task_id='9102', stratum=_DF,
        cost_basis=CostBasis.SUBSCRIPTION, state=ShadowCellState.FAILED, reason=LOST_TO_RESTARTS,
        attempts=3, abandoned_cost_usd=None, abandoned_cost_credits=None,
    )
    _implementer(project, 'one-9103', ONE_STEP, '9103', metrics={**_TIMED, **_SUBSCRIPTION_SPEND}, **subscribed)
    written = EventStore(project.db_path, 'run-golden').emit(
        EventType.shadow_cell_skipped,
        task_id='9104',
        data={
            'reason': ShadowSkipReason.NO_CREDENTIALS.value,
            'shape': ShadowShape.IMPLEMENTER.value,
            'candidate': ONE_STEP,
        },
    )
    assert written is not None


def _judge(candidate: ShadowCell, control: ShadowCell) -> None:
    sampled = swap_sampled(candidate.task_id, candidate.candidate)
    write_judgement(
        candidate, control,
        seat(candidate, JudgeName.OPUS, Side.CANDIDATE, swap=Side.CANDIDATE if sampled else None),
        seat(candidate, JudgeName.SOL, Side.TIE, swap=Side.TIE if sampled else None),
    )


def _seed_consequence(project: SeededProject) -> None:
    """Fable's and Opus's chains: plans with their leg 2, declines, and a leg 1 excluded at the cap."""
    _chain(project, FABLE, '9201', leg_two_cost=3.0)
    _chain(project, FABLE, '9202', leg_two_cost=3.5, leg_two_metrics=_FAILING)
    _leg_one(project, FABLE, '9203', terminal_kind='declined')
    seed_cell(
        project.store, cell_id=f'{FABLE}-9204-leg1', shape=ShadowShape.ARCHITECT, candidate=FABLE,
        task_id='9204', state=ShadowCellState.CAP_EXCLUDED,
    )
    _chain(project, OPUS, '9201', leg_two_cost=4.0)
    _chain(project, OPUS, '9202', leg_two_cost=4.5)
    _chain(project, OPUS, '9203', leg_two_cost=5.0, leg_two_metrics=BLOCKED_REVIEW_METRICS)
    _leg_one(project, OPUS, '9204', terminal_kind='declined')


def _leg_one(project: SeededProject, candidate: str, task: str, *, terminal_kind: str) -> ShadowCell:
    planned = terminal_kind == 'planned'
    return seed_architect_cell(
        project, terminal_kind=terminal_kind, plan_steps=4 if planned else 0,
        plan_quality=0.8 if planned else None, cell_id=f'{candidate}-{task}-leg1',
        candidate=candidate, task_id=task, cost_usd=1.5,
    )


def _chain(
    project: SeededProject, candidate: str, task: str, *, leg_two_cost: float,
    leg_two_metrics: Mapping[str, Any] | None = None,
) -> None:
    leg_one = _leg_one(project, candidate, task, terminal_kind='planned')
    seed_scored_cell(
        project, metrics={**_TIMED, **(leg_two_metrics or {})}, cell_id=f'{candidate}-{task}-leg2',
        shape=ShadowShape.ARCHITECT_CONSEQUENCE, candidate=candidate, task_id=task,
        parent_cell_id=leg_one.cell_id, plan_source=PlanSource.CANDIDATE, cost_usd=leg_two_cost,
    )


def _seed_end_to_end(project: SeededProject) -> None:
    seed_scored_cell(
        project, metrics=_TIMED, cell_id='e2e-9301', shape=ShadowShape.END_TO_END,
        candidate=METERED, task_id='9301', cost_usd=6.0,
    )
    seed_scored_cell(
        project, metrics={**_TIMED, **_FAILING}, cell_id='e2e-9302', shape=ShadowShape.END_TO_END,
        candidate=METERED, task_id='9302', cost_usd=7.0,
    )
