"""The trigger and skip vocabulary of the auto-eval redo hook,
``orchestrator/src/orchestrator/harness.py::Harness._maybe_auto_eval``."""

from __future__ import annotations

import enum
from collections.abc import Collection, Mapping
from dataclasses import dataclass

from orchestrator.workflow_types import WorkflowOutcome

# Block categories that never trigger an auto-eval redo whatever their phase:
# they report the worktree, the host or the run's wall clock, not the plan, so
# a full-path redo would meet the same failure. The WorktreeConflictError row
# of orchestrator/src/orchestrator/workflow_types.py::_disposition_table routes
# to worktree_rebase_conflict, and its BranchResetError and VerifyInfraError
# rows to branch_reset and infra_issue. wip_conflict stays for the
# merge-halt records and for rows filed before task 4838 split it.
AUTO_EVAL_EXCLUDED_BLOCK_CATEGORIES: frozenset[str] = frozenset(
    {'worktree_rebase_conflict', 'wip_conflict', 'infra_issue', 'branch_reset'},
)


class AutoEvalSkipReason(enum.StrEnum):
    BLOCK_PHASE_NOT_ELIGIBLE = 'block_phase_not_eligible'
    BLOCK_CATEGORY_EXCLUDED = 'block_category_excluded'
    ORIGINAL_IS_REDO = 'original_is_redo'
    BUDGET_EXHAUSTED = 'budget_exhausted'
    SUBMIT_PRODUCED_NO_REDO = 'submit_produced_no_redo'
    PENDING_FLIP_FAILED = 'pending_flip_failed'
    HOOK_RAISED = 'hook_raised'


@dataclass(frozen=True)
class AutoEvalSkip:
    reason: AutoEvalSkipReason
    redo_task_id: str | None = None


@dataclass(frozen=True)
class OptimisticBlock:
    optimistic_path: str
    static_skip: AutoEvalSkip | None


def optimistic_block(
    *,
    outcome: WorkflowOutcome,
    block_phase: str,
    block_category: str,
    task_metadata: Mapping,
    eligible_phases: Collection[str],
) -> OptimisticBlock | None:
    """The optimistic-path block the hook must account for, or None when this is no trigger.

    A static skip is decided without I/O, in precedence order: the original is
    itself a redo, then an ineligible phase, then an excluded category.
    """
    if outcome != WorkflowOutcome.BLOCKED:
        return None
    optimistic_path = str(task_metadata.get('optimistic_path') or '')
    if not optimistic_path:
        return None
    return OptimisticBlock(
        optimistic_path,
        _static_skip(block_phase, block_category, task_metadata, eligible_phases),
    )


def _static_skip(
    block_phase: str,
    block_category: str,
    task_metadata: Mapping,
    eligible_phases: Collection[str],
) -> AutoEvalSkip | None:
    if task_metadata.get('auto_eval_redo'):
        return AutoEvalSkip(AutoEvalSkipReason.ORIGINAL_IS_REDO)
    if block_phase not in eligible_phases:
        return AutoEvalSkip(AutoEvalSkipReason.BLOCK_PHASE_NOT_ELIGIBLE)
    if block_category in AUTO_EVAL_EXCLUDED_BLOCK_CATEGORIES:
        return AutoEvalSkip(AutoEvalSkipReason.BLOCK_CATEGORY_EXCLUDED)
    return None
