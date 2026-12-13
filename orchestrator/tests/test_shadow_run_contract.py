"""The typed boundary of one cell's run (plans/live-shadow-eval-prd.md C2).

What a runner is handed (``CellRequest``), what it reports
(``CellRunOutcome``), and the cell successor that report maps to
(``run_end_change``).
"""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest
from _steward_shadow_doubles import steward_l0, steward_result

from orchestrator.evals.configs import get_config_by_name
from orchestrator.evals.metrics import EvalMetrics
from orchestrator.run_store import ShadowCell
from orchestrator.shadow_run_contract import (
    CellEndReason,
    CellRequest,
    CellRunOutcome,
    RunEnd,
    run_end_change,
    runner_raised_reason,
)
from orchestrator.shadow_types import CostBasis, ShadowCellState, ShadowShape

_S = ShadowCellState
_TIP_SHA = 'c' * 40
_OPENED_AT = datetime(2026, 10, 19, 12, 0, tzinfo=UTC)
_RUN_ENDED_AT = _OPENED_AT + timedelta(hours=1)
_RESULT = Path('/tmp/result.json')


def _cell(shape: ShadowShape, **overrides) -> ShadowCell:
    fields = {
        'cell_id': '01JCELLAAAAAAAAAAAAAAAAAAA',
        'project_id': 'dark_factory',
        'task_id': '4242',
        'shape': shape,
        'candidate': 'glm-5.3-endpoint',
        'incumbent': 'claude-opus-high',
        'stratum': ('df', 'feature', 'full'),
        'base_sha': 'a' * 40,
        'state': ShadowCellState.OPENED,
        'cost_basis': CostBasis.METERED,
        'configured_model': 'MiniMax-M3.1-Flash',
        'opened_at': _OPENED_AT,
        'settle_deadline': _OPENED_AT + timedelta(hours=168),
    }
    fields.update(overrides)
    return ShadowCell(**fields)


@pytest.mark.parametrize(
    'run',
    [
        {'end': RunEnd.COMPLETED, 'metrics': EvalMetrics(), 'result_path': _RESULT},
        {'end': RunEnd.STUCK},
    ],
    ids=lambda run: run['end'].value,
)
def test_the_run_end_change_carries_the_outcomes_tip(run):
    outcome = CellRunOutcome(tip_sha=_TIP_SHA, **run)

    assert run_end_change(outcome, _RUN_ENDED_AT).tip_sha == _TIP_SHA


def test_a_stuck_run_is_cap_excluded_as_stuck_keeping_its_cost_and_served_model():
    outcome = CellRunOutcome(
        end=RunEnd.STUCK, cost_usd=1.25, cost_credits=40.0, served_model='glm-5.3',
    )

    change = run_end_change(outcome, datetime(2026, 12, 11, tzinfo=UTC))

    assert change.state is _S.CAP_EXCLUDED
    assert change.reason == CellEndReason.STUCK.value == 'stuck'
    assert (change.cost_usd, change.cost_credits, change.served_model) == (1.25, 40.0, 'glm-5.3')


class TestProviderLimit:
    def test_a_provider_limit_run_is_cap_excluded_by_its_own_reason(self):
        change = run_end_change(CellRunOutcome(RunEnd.PROVIDER_LIMIT), datetime(2026, 12, 8, tzinfo=UTC))

        assert change.state is _S.CAP_EXCLUDED
        assert change.reason == 'provider_limit'


@pytest.mark.parametrize(
    'end', [end for end in RunEnd if end is not RunEnd.COMPLETED], ids=lambda end: end.value,
)
def test_every_run_that_did_not_complete_is_cap_excluded_by_its_own_reason(end):
    outcome = CellRunOutcome(
        end, cost_usd=0.5, cost_credits=12.0, served_model='glm-5.3', tip_sha=_TIP_SHA,
    )

    change = run_end_change(outcome, _RUN_ENDED_AT)

    assert change.state is _S.CAP_EXCLUDED
    assert change.at == _RUN_ENDED_AT
    assert change.reason == CellEndReason(end.value).value
    assert (change.cost_usd, change.cost_credits, change.served_model, change.tip_sha) == (
        0.5, 12.0, 'glm-5.3', _TIP_SHA,
    )


def test_a_completed_run_awaits_its_reference_carrying_its_result():
    outcome = CellRunOutcome(
        RunEnd.COMPLETED,
        metrics=EvalMetrics(),
        result_path=_RESULT,
        cost_usd=0.5,
        cost_credits=12.0,
        served_model='glm-5.3',
        tip_sha=_TIP_SHA,
    )

    change = run_end_change(outcome, _RUN_ENDED_AT)

    assert change.state is _S.AWAITING_REFERENCE
    assert change.at == _RUN_ENDED_AT
    assert change.reason is None
    assert (change.result_path, change.cost_usd, change.cost_credits) == (_RESULT, 0.5, 12.0)
    assert (change.served_model, change.tip_sha) == ('glm-5.3', _TIP_SHA)


@pytest.mark.parametrize(
    'measurement',
    [
        {'result_path': _RESULT},
        {'metrics': EvalMetrics(), 'steward': steward_result(), 'result_path': _RESULT},
        {'metrics': EvalMetrics()},
    ],
    ids=['no-measurement', 'both-measurements', 'no-result-path'],
)
def test_a_completed_run_carries_exactly_one_measurement_and_its_result(measurement):
    with pytest.raises(ValueError, match='CellRunOutcome'):
        CellRunOutcome(RunEnd.COMPLETED, **measurement)


def test_a_run_that_did_not_complete_needs_no_measurement():
    assert CellRunOutcome(RunEnd.USAGE_CAP).metrics is None


def test_a_steward_cell_request_carries_its_l0():
    candidate = get_config_by_name('glm-5.3-endpoint')
    assert candidate is not None
    steward_cell = _cell(ShadowShape.STEWARD, escalation_id='esc-4242-1')

    with pytest.raises(ValueError, match='CellRequest'):
        CellRequest(cell=steward_cell, task={'id': '4242'}, candidate=candidate)


def test_a_phase_cell_request_carries_no_l0(tmp_path):
    candidate = get_config_by_name('glm-5.3-endpoint')
    assert candidate is not None
    phase_cell = _cell(ShadowShape.ARCHITECT)

    with pytest.raises(ValueError, match='CellRequest'):
        CellRequest(
            cell=phase_cell,
            task={'id': '4242'},
            candidate=candidate,
            steward=steward_l0(worktree=tmp_path),
        )


def test_a_runner_raised_reason_names_the_exception_class():
    assert runner_raised_reason(RuntimeError('x')) == 'runner_raised:RuntimeError'
