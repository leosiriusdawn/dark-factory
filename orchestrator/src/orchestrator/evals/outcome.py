"""The outcome vocabulary of one persisted eval cell, and which outcomes exclude it."""

from __future__ import annotations

from enum import StrEnum

from orchestrator.workflow_types import WorkflowOutcome


class EvalOutcome(StrEnum):
    DONE = 'done'
    PLANNED = 'planned'
    BLOCKED = 'blocked'
    REQUEUED = 'requeued'
    ESCALATED = 'escalated'
    CANCELLED = 'cancelled'
    MERGE_DEFERRED = 'merge-deferred'
    SOFT_CANCELLED = 'soft-cancelled'
    TIMEOUT = 'timeout'
    CAP_PATIENCE_SPENT = 'cap_patience_spent'
    """The cell waited out the cap-wait sanity bound on the account pool, so it says nothing of the candidate."""
    PROVIDER_LIMIT = 'provider_limit'
    """The candidate's provider refused on its own quota or billing, so the cell says nothing of the candidate."""
    STUCK = 'stuck'
    """A shadow cell spent its stuck limit of active time without ending, so it was cut off unjudged."""

    @classmethod
    def of_workflow(cls, outcome: WorkflowOutcome) -> EvalOutcome:
        return cls(outcome.value)


EXCLUDED_OUTCOMES: frozenset[EvalOutcome] = frozenset({
    EvalOutcome.CAP_PATIENCE_SPENT,
    EvalOutcome.PROVIDER_LIMIT,
    EvalOutcome.STUCK,
})
"""A limit, not the candidate, ended the cell, so no scorer may read it as a model failure."""


def is_excluded_outcome(outcome: str) -> bool:
    return outcome in EXCLUDED_OUTCOMES


_RECORDED_VALUES: frozenset[str] = frozenset(o.value for o in EvalOutcome)


def is_recorded_outcome(outcome: str) -> bool:
    return outcome in _RECORDED_VALUES
