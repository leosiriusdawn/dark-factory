"""Retire open ``dependency_capability`` escalations whose cited-dependency premise was withdrawn (task 3048).

``orchestrator/src/orchestrator/harness.py::Harness._block_and_escalate_delivered_check``
blocks a dependent and files the record when a cited dependency (the record's
``delivered_check_owner.task_id``) is terminal and a check it declares keeps
failing on main.  That premise has three conjuncts: the cited dependency is
still one of the dependent's dependencies, it is still terminal, and it still
declares the check.  When any one of them stops holding the block no longer
has a reason, and re-pending the dependent is safe: its dependency gate and the
delivered-check gate re-judge it against its current dependencies.
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from enum import StrEnum
from typing import Any

from escalation.categories import EscalationCategory
from escalation.models import Escalation
from shared.declared_checks import declared_checks
from shared.task_fields import dependency_ids
from shared.task_metadata_wire import coerce_task_metadata

from orchestrator.task_status import TERMINAL_STATUSES

FILER_ROLE = 'orchestrator-scheduler'


class PremiseState(StrEnum):
    INTACT = 'intact'
    EDGE_REMOVED = 'edge-removed'
    DEP_REOPENED = 'dep-reopened'
    CHECK_UNDECLARED = 'check-undeclared'
    UNREADABLE = 'unreadable'


WITHDRAWN_STATES: frozenset[PremiseState] = frozenset({
    PremiseState.EDGE_REMOVED, PremiseState.DEP_REOPENED, PremiseState.CHECK_UNDECLARED,
})


@dataclass(frozen=True)
class PremiseVerdict:
    state: PremiseState
    cited_dep: str
    check_name: str
    current_deps: tuple[str, ...] = ()
    dep_status: str | None = None

    @property
    def withdrawn(self) -> bool:
        return self.state in WITHDRAWN_STATES


def is_premise_record(record: Escalation) -> bool:
    """Whether *record* is an open, owner-bearing record this module can judge."""
    return (
        record.status == 'pending'
        and record.category == EscalationCategory.DEPENDENCY_CAPABILITY
        and record.agent_role == FILER_ROLE
        and not record.members
        and record.delivered_check_owner is not None
    )


def judge_premise(
    record: Escalation,
    *,
    dependent: Mapping[str, Any] | None,
    dep_status: str | None,
    dep_row: Mapping[str, Any] | None,
) -> PremiseVerdict:
    """Judge whether *record*'s premise still holds; evidence is read in conjunct order.

    *dependent* is the blocked task's row, *dep_status* and *dep_row* the cited
    dependency's status and row.  Missing or unreadable evidence is UNREADABLE,
    which never withdraws.
    """
    owner = record.delivered_check_owner
    if owner is None:
        raise ValueError(f'{record.id} carries no delivered_check_owner; it is not a premise record')
    dep, check_name = str(owner['task_id']), owner['check_name']
    current_deps = tuple(dependency_ids(dependent)) if dependent is not None else ()

    def verdict(state: PremiseState) -> PremiseVerdict:
        return PremiseVerdict(state, dep, check_name, current_deps, dep_status)

    if dependent is None:
        return verdict(PremiseState.UNREADABLE)
    if dep not in current_deps:
        return verdict(PremiseState.EDGE_REMOVED)
    if dep_status is None:
        return verdict(PremiseState.UNREADABLE)
    if dep_status not in TERMINAL_STATUSES:
        return verdict(PremiseState.DEP_REOPENED)
    return verdict(_check_declaration(dep_row, check_name))


def _check_declaration(dep_row: Mapping[str, Any] | None, check_name: str) -> PremiseState:
    metadata = coerce_task_metadata(dep_row.get('metadata')) if dep_row is not None else None
    if metadata is None:
        return PremiseState.UNREADABLE
    declared = declared_checks(metadata)
    if any(check.get('name') == check_name for check in declared.checks):
        return PremiseState.INTACT
    if declared.unreadable:
        return PremiseState.UNREADABLE
    return PremiseState.CHECK_UNDECLARED
