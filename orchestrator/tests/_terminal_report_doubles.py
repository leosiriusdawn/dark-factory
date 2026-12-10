"""A real ``TerminalReport`` for a workflow double that decides only how its run ended."""

from __future__ import annotations

from orchestrator.workflow_types import TerminalReport, WorkflowOutcome, WorkflowState


def ended(outcome: WorkflowOutcome) -> TerminalReport:
    """The report of a run that ended *outcome*, in the state of that name, stating nothing else."""
    return TerminalReport(
        outcome=outcome, reason='', phase=WorkflowState(outcome.value), detail='', category=None,
    )
