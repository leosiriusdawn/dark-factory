"""The pure restart policy, ``shadow_restart_policy.py`` (task 11773).

What becomes of a shadow cell a restart interrupted: it re-runs from scratch,
or it ends lost to restarts with the reason it may not re-run.
"""

from __future__ import annotations

import pytest
from _shadow_report_seed import build_cell
from _steward_shadow_doubles import steward_cell

from orchestrator.event_store import ShadowSkipReason
from orchestrator.shadow_open_policy import HostVerdict, ReopenInputs
from orchestrator.shadow_restart_policy import (
    RESTART_ATTEMPT_LIMIT,
    RerunRefusal,
    RestartEnd,
    restart_end,
)
from orchestrator.shadow_run_contract import CellEndReason
from orchestrator.shadow_types import ShadowCellState, ShadowShape


def _inputs(**overrides) -> ReopenInputs:
    """Reopen inputs that pass every gate."""
    fields = {
        'shape': ShadowShape.IMPLEMENTER,
        'enabled': True,
        'enabled_shapes': frozenset(ShadowShape),
        'paused': False,
        'isolation_available': True,
        'spent_usd': 0.0,
        'daily_budget_usd': 50.0,
        'host': HostVerdict.CLEAR,
    }
    fields.update(overrides)
    return ReopenInputs(**fields)


def _orphan(attempts: int = 1, **overrides):
    abandoned = {} if attempts == 1 else {'abandoned_cost_usd': None, 'abandoned_cost_credits': None}
    return build_cell(
        state=ShadowCellState.RUNNING, run_id='run-dead', attempts=attempts,
        **abandoned, **overrides,
    )


def test_the_attempt_limit_is_three_restarts():
    assert RESTART_ATTEMPT_LIMIT == 3


@pytest.mark.parametrize('paused', [False, True])
def test_a_steward_cell_is_never_re_run(paused):
    cell = steward_cell(state=ShadowCellState.RUNNING, run_id='run-dead')
    end = restart_end(cell, _inputs(shape=ShadowShape.STEWARD, paused=paused))
    assert end == RestartEnd(refusal=RerunRefusal.SHAPE_NOT_RERUN)


@pytest.mark.parametrize('paused', [False, True], ids=['gates-clear', 'paused'])
def test_a_cell_out_of_attempts_is_lost_whatever_the_gates(paused):
    cell = _orphan(attempts=RESTART_ATTEMPT_LIMIT)
    assert restart_end(cell, _inputs(paused=paused)) == RestartEnd(
        refusal=RerunRefusal.ATTEMPTS_SPENT,
    )


@pytest.mark.parametrize(
    'facts,reason',
    [
        ({'enabled': False}, ShadowSkipReason.SHAPE_DISABLED),
        ({'paused': True}, ShadowSkipReason.PAUSED),
        ({'isolation_available': False}, ShadowSkipReason.ISOLATION_UNAVAILABLE),
        ({'spent_usd': 50.0}, ShadowSkipReason.BUDGET_EXHAUSTED),
        ({'host': HostVerdict.SATURATED}, ShadowSkipReason.HOST_SATURATED),
    ],
    ids=lambda value: value.value if isinstance(value, ShadowSkipReason) else '',
)
def test_a_refusing_gate_ends_the_cell_with_its_reason(facts, reason):
    cell = _orphan(attempts=RESTART_ATTEMPT_LIMIT - 1)
    assert restart_end(cell, _inputs(**facts)) == RestartEnd(refusal=reason)


@pytest.mark.parametrize('attempts', range(1, RESTART_ATTEMPT_LIMIT))
def test_a_phase_cell_with_attempts_left_and_clear_gates_re_runs(attempts):
    assert restart_end(_orphan(attempts=attempts), _inputs()) is None


@pytest.mark.parametrize(
    'refusal', [*RerunRefusal, ShadowSkipReason.PAUSED], ids=lambda refusal: refusal.value,
)
def test_every_restart_end_is_lost_to_restarts(refusal):
    assert RestartEnd(refusal=refusal).reason is CellEndReason.LOST_TO_RESTARTS
