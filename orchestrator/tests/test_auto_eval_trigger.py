"""The pure auto-eval trigger gate: which blocks the redo hook considers, and why it declines."""

from __future__ import annotations

import dataclasses

import pytest

from orchestrator.auto_eval_trigger import (
    AUTO_EVAL_EXCLUDED_BLOCK_CATEGORIES,
    AutoEvalSkip,
    AutoEvalSkipReason,
    OptimisticBlock,
    optimistic_block,
)
from orchestrator.workflow_types import WorkflowOutcome

_ELIGIBLE = frozenset({'plan', 'execute', 'verify', 'review'})


def _block(
    *,
    outcome: WorkflowOutcome = WorkflowOutcome.BLOCKED,
    block_phase: str = 'verify',
    block_category: str = 'task_failure',
    task_metadata: dict | None = None,
) -> OptimisticBlock | None:
    if task_metadata is None:
        task_metadata = {'optimistic_path': 'simple_task'}
    return optimistic_block(
        outcome=outcome,
        block_phase=block_phase,
        block_category=block_category,
        task_metadata=task_metadata,
        eligible_phases=_ELIGIBLE,
    )


def test_the_skip_vocabulary_is_closed():
    assert {r.value for r in AutoEvalSkipReason} == {
        'block_phase_not_eligible',
        'block_category_excluded',
        'original_is_redo',
        'budget_exhausted',
        'submit_produced_no_redo',
        'pending_flip_failed',
        'hook_raised',
    }


def test_the_excluded_categories():
    assert AUTO_EVAL_EXCLUDED_BLOCK_CATEGORIES == frozenset(
        {'wip_conflict', 'infra_issue', 'branch_reset'},
    )


def test_trigger_values_are_frozen():
    skip = AutoEvalSkip(AutoEvalSkipReason.BUDGET_EXHAUSTED)
    assert skip.redo_task_id is None
    with pytest.raises(dataclasses.FrozenInstanceError):
        skip.reason = AutoEvalSkipReason.HOOK_RAISED  # type: ignore[misc]
    block = OptimisticBlock('simple_task', None)
    with pytest.raises(dataclasses.FrozenInstanceError):
        block.optimistic_path = 'x'  # type: ignore[misc]


@pytest.mark.parametrize('outcome', [WorkflowOutcome.DONE, WorkflowOutcome.REQUEUED])
def test_an_unblocked_outcome_is_not_a_trigger(outcome: WorkflowOutcome):
    assert _block(outcome=outcome) is None


@pytest.mark.parametrize('task_metadata', [{}, {'optimistic_path': ''}, {'optimistic_path': None}])
def test_a_full_path_dispatch_is_not_a_trigger(task_metadata: dict):
    assert _block(task_metadata=task_metadata) is None


def test_an_eligible_optimistic_block_triggers_with_no_skip():
    assert _block() == OptimisticBlock('simple_task', None)


@pytest.mark.parametrize(
    ('block_phase', 'block_category', 'extra_metadata', 'reason'),
    [
        ('verify', 'task_failure', {'auto_eval_redo': True}, AutoEvalSkipReason.ORIGINAL_IS_REDO),
        ('merge', 'task_failure', {'auto_eval_redo': True}, AutoEvalSkipReason.ORIGINAL_IS_REDO),
        ('merge', 'task_failure', {}, AutoEvalSkipReason.BLOCK_PHASE_NOT_ELIGIBLE),
        ('escalated', 'task_failure', {}, AutoEvalSkipReason.BLOCK_PHASE_NOT_ELIGIBLE),
        ('', 'task_failure', {}, AutoEvalSkipReason.BLOCK_PHASE_NOT_ELIGIBLE),
        ('plan', 'wip_conflict', {}, AutoEvalSkipReason.BLOCK_CATEGORY_EXCLUDED),
        ('plan', 'infra_issue', {}, AutoEvalSkipReason.BLOCK_CATEGORY_EXCLUDED),
        ('plan', 'branch_reset', {}, AutoEvalSkipReason.BLOCK_CATEGORY_EXCLUDED),
        ('merge', 'infra_issue', {}, AutoEvalSkipReason.BLOCK_PHASE_NOT_ELIGIBLE),
    ],
)
def test_static_skips(
    block_phase: str, block_category: str, extra_metadata: dict, reason: AutoEvalSkipReason,
):
    block = _block(
        block_phase=block_phase,
        block_category=block_category,
        task_metadata={'optimistic_path': 'simple_task', **extra_metadata},
    )
    assert block == OptimisticBlock('simple_task', AutoEvalSkip(reason))


def test_the_optimistic_path_is_carried_verbatim():
    block = _block(task_metadata={'optimistic_path': 'revalidation_skip'})
    assert block is not None
    assert block.optimistic_path == 'revalidation_skip'
