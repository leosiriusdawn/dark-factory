"""The eval outcome vocabulary covers every workflow ending and names which outcomes exclude a cell."""

from __future__ import annotations

import json

import pytest

from orchestrator.evals.outcome import EvalOutcome, is_excluded_outcome, is_recorded_outcome
from orchestrator.evals.results import EvalResult, ResultStore, load_result
from orchestrator.workflow_types import WorkflowOutcome

pytestmark = pytest.mark.medium


@pytest.mark.parametrize('workflow_outcome', list(WorkflowOutcome))
def test_every_workflow_outcome_has_an_eval_outcome(workflow_outcome: WorkflowOutcome) -> None:
    outcome = EvalOutcome.of_workflow(workflow_outcome)

    assert isinstance(outcome, EvalOutcome)
    assert outcome.value == workflow_outcome.value


@pytest.mark.parametrize('outcome', [
    'cap_patience_spent',
    'provider_limit',
    EvalOutcome.CAP_PATIENCE_SPENT,
    EvalOutcome.PROVIDER_LIMIT,
])
def test_a_limit_outcome_is_excluded(outcome: str) -> None:
    assert is_excluded_outcome(outcome)


@pytest.mark.parametrize('outcome', ['done', 'blocked', 'timeout', 'cancelled', 'crashed'])
def test_any_other_outcome_is_not_excluded(outcome: str) -> None:
    assert not is_excluded_outcome(outcome)


@pytest.mark.parametrize('value', [o.value for o in EvalOutcome])
def test_a_vocabulary_value_is_a_recorded_outcome(value: str) -> None:
    assert is_recorded_outcome(value)


@pytest.mark.parametrize('value', ['crashed', 'unknown', 'success', ''])
def test_a_launcher_status_is_not_a_recorded_outcome(value: str) -> None:
    assert not is_recorded_outcome(value)


def test_an_excluded_outcome_persists_as_its_plain_value(tmp_path) -> None:
    result = EvalResult(
        task_id='df_task_1', config_name='cfg', outcome=EvalOutcome.PROVIDER_LIMIT,
        metrics={}, worktree_path='/absent', run_id='run-a',
    )

    path = ResultStore(tmp_path).save(result)
    loaded = load_result(path)

    assert json.loads(path.read_text())['outcome'] == 'provider_limit'
    assert loaded.outcome == EvalOutcome.PROVIDER_LIMIT
    assert is_excluded_outcome(loaded.outcome)
