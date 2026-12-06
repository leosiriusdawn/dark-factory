"""One runs.db ``task_results`` row, as the typed record its readers return.

Shared by the task-spend classifier and digest tests, so a TaskResultRecord
field change is made here once and neither test file imports from the other.
"""

from __future__ import annotations

from orchestrator.run_store import TaskResultRecord
from orchestrator.workflow_types import WorkflowOutcome


def result_row(
    task_id: str,
    outcome: WorkflowOutcome,
    *,
    cost: float = 1.0,
    steward: float = 0.0,
    block_reason: str | None = '',
) -> TaskResultRecord:
    """A row of *outcome* costing *cost* agent and *steward* steward dollars; the rest zeroed."""
    return TaskResultRecord(
        run_id='run-1',
        project_id='dark_factory',
        task_id=task_id,
        title=None,
        outcome=outcome,
        cost_usd=cost,
        steward_cost_usd=steward,
        steward_invocations=0,
        duration_ms=0,
        agent_invocations=0,
        execute_iterations=0,
        verify_attempts=0,
        review_cycles=0,
        completed_at=None,
        block_reason=block_reason,
        block_phase=None,
        charter_class=None,
    )
