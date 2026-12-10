"""Retire open ``dependency_capability`` escalations whose cited-dependency premise was withdrawn (task 3048).

``orchestrator/src/orchestrator/harness.py::Harness._block_and_escalate_delivered_check``
blocks a dependent and files the record when a cited dependency (the record's
``delivered_check_owner.task_id``) is terminal and a check it declares keeps
failing on main.  That premise has three conjuncts: the cited dependency is
still one of the dependent's dependencies, it is still terminal, and it still
declares the check.  When any one of them stops holding the block no longer
has a reason, and re-pending the dependent is safe: its dependency gate and the
delivered-check gate re-judge it against its current dependencies.

:func:`judge_premise` is the pure rule.  :class:`StalePremiseSweep` reads the
evidence, holds a record a pending L2 or a declared pin protects, and
dismisses a withdrawn one with ``resolution_action='resume'``, which the
harness's resolve callback turns into a re-pend unless a live claimant or the
re-block guard holds the task.
"""

from __future__ import annotations

import logging
from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from enum import StrEnum
from typing import Any, Protocol

from escalation.categories import EscalationCategory
from escalation.declared_pins import blocking_pin_declarations
from escalation.models import DeliveredCheckOwner, Escalation
from escalation.queue import EscalationQueue, blank_resolve_outcome
from shared.declared_checks import declared_checks
from shared.task_fields import dependency_ids
from shared.task_metadata_wire import coerce_task_metadata

from orchestrator.escalation_moot_sweep import SWEEP_ROLE
from orchestrator.event_store import EventStore, EventType
from orchestrator.task_status import TERMINAL_STATUSES

logger = logging.getLogger(__name__)

FILER_ROLE = 'orchestrator-scheduler'
RESOLUTION_CLASS = 'stale-premise'
RESOLUTION_ACTION = 'resume'


class PremiseState(StrEnum):
    INTACT = 'intact'
    EDGE_REMOVED = 'edge-removed'
    DEP_REOPENED = 'dep-reopened'
    CHECK_UNDECLARED = 'check-undeclared'
    UNREADABLE = 'unreadable'


_WITHDRAWAL_CLAUSES: Mapping[PremiseState, str] = {
    PremiseState.EDGE_REMOVED: 'task {dependent} no longer depends on task {dep}',
    PremiseState.DEP_REOPENED: 'task {dep} is now {dep_status}',
    PremiseState.CHECK_UNDECLARED: 'task {dep} no longer declares check {check!r}',
}
WITHDRAWN_STATES: frozenset[PremiseState] = frozenset(_WITHDRAWAL_CLAUSES)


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
    dependency's status and row.  Missing or unreadable evidence, a row field
    included, is UNREADABLE, which never withdraws.
    """
    return _relate(record, dependent, dep_status).judge(dep_row)


@dataclass(frozen=True)
class _Relation:
    """The first two conjuncts judged; ``state`` is None while both hold."""

    state: PremiseState | None
    cited_dep: str
    check_name: str
    current_deps: tuple[str, ...]
    dep_status: str | None

    @property
    def needs_dep_row(self) -> bool:
        return self.state is None

    def judge(self, dep_row: Mapping[str, Any] | None) -> PremiseVerdict:
        state = self.state if self.state is not None else _check_declaration(
            dep_row, self.check_name,
        )
        return PremiseVerdict(
            state, self.cited_dep, self.check_name, self.current_deps, self.dep_status,
        )


def _relate(
    record: Escalation, dependent: Mapping[str, Any] | None, dep_status: str | None,
) -> _Relation:
    dep = _cited_dep(record)
    current_deps = _current_deps(dependent)
    return _Relation(
        _relation_state(dep, current_deps, dep_status),
        dep, _owner(record)['check_name'], current_deps or (), dep_status,
    )


def _owner(record: Escalation) -> DeliveredCheckOwner:
    owner = record.delivered_check_owner
    if owner is None:
        raise ValueError(f'{record.id} carries no delivered_check_owner; it is not a premise record')
    return owner


def _cited_dep(record: Escalation) -> str:
    return str(_owner(record)['task_id'])


def _current_deps(dependent: Mapping[str, Any] | None) -> tuple[str, ...] | None:
    """The dependent's dependency ids, or None when its row or the field is missing."""
    if dependent is None or dependent.get('dependencies') is None:
        return None
    return tuple(dependency_ids(dependent))


def _relation_state(
    dep: str, current_deps: tuple[str, ...] | None, dep_status: str | None,
) -> PremiseState | None:
    if current_deps is None:
        return PremiseState.UNREADABLE
    if dep not in current_deps:
        return PremiseState.EDGE_REMOVED
    if dep_status is None:
        return PremiseState.UNREADABLE
    if dep_status not in TERMINAL_STATUSES:
        return PremiseState.DEP_REOPENED
    return None


def _check_declaration(dep_row: Mapping[str, Any] | None, check_name: str) -> PremiseState:
    if dep_row is None or dep_row.get('metadata') is None:
        return PremiseState.UNREADABLE
    metadata = coerce_task_metadata(dep_row['metadata'])
    if metadata is None:
        return PremiseState.UNREADABLE
    declared = declared_checks(metadata)
    if any(check.get('name') == check_name for check in declared.checks):
        return PremiseState.INTACT
    if declared.unreadable:
        return PremiseState.UNREADABLE
    return PremiseState.CHECK_UNDECLARED


class PremiseTaskStore(Protocol):
    async def get_task(self, task_id: str, /) -> dict | None: ...

    async def get_statuses(self, ids: list[str]) -> tuple[dict[str, str], Exception | None]: ...


class StalePremiseSweep:
    def __init__(
        self,
        *,
        queue: EscalationQueue,
        store: PremiseTaskStore,
        event_store: EventStore | None = None,
    ) -> None:
        self._queue = queue
        self._store = store
        self._event_store = event_store

    async def run(self, records: Iterable[Escalation]) -> frozenset[str]:
        """Dismiss every withdrawn-premise record in *records*; return the ids closed.

        A failed status read closes nothing this pass.  A failure on one record
        is logged and skips only that record.
        """
        premise_records = [r for r in records if is_premise_record(r)]
        if not premise_records:
            return frozenset()
        candidates = self._unprotected(premise_records)
        if not candidates:
            return frozenset()
        dep_statuses = await self._dep_statuses(candidates)
        if dep_statuses is None:
            return frozenset()
        closed: set[str] = set()
        for record in candidates:
            try:
                verdict = await self._judge(record, dep_statuses.get(_cited_dep(record)))
                if verdict.withdrawn and self._close(record, verdict):
                    closed.add(record.id)
            except Exception:
                logger.warning(
                    'Stale-premise sweep: failed on %s; skipping it this pass',
                    record.id, exc_info=True,
                )
        return frozenset(closed)

    def _unprotected(self, records: list[Escalation]) -> list[Escalation]:
        """*records* less those a pending L2 parent lists or a declared pin protects."""
        parented = self._queue.pending_l2_parents(r.id for r in records)
        return [
            r for r in records
            if r.id not in parented and not blocking_pin_declarations([r])
        ]

    async def _dep_statuses(self, records: list[Escalation]) -> dict[str, str] | None:
        """The cited dependencies' statuses, or None when the read failed."""
        deps = sorted({_cited_dep(r) for r in records})
        statuses, err = await self._store.get_statuses(deps)
        if err is not None:
            logger.info(
                'Stale-premise sweep: get_statuses failed (%s); closing nothing this pass', err,
            )
            return None
        return statuses

    async def _judge(self, record: Escalation, dep_status: str | None) -> PremiseVerdict:
        relation = _relate(record, await self._store.get_task(record.task_id), dep_status)
        dep_row = (
            await self._store.get_task(relation.cited_dep) if relation.needs_dep_row else None
        )
        return relation.judge(dep_row)

    def _close(self, record: Escalation, verdict: PremiseVerdict) -> bool:
        """Dismiss *record* with a resume; False when another closer got there first."""
        outcome = blank_resolve_outcome()
        self._queue.resolve(
            record.id, _resolution_text(record, verdict), dismiss=True,
            resolved_by=SWEEP_ROLE, resolution_class=RESOLUTION_CLASS,
            resolution_action=RESOLUTION_ACTION, outcome=outcome,
        )
        if not outcome['applied']:
            logger.info(
                'Stale-premise sweep: %s was already %s (by %s); not claiming it',
                record.id, outcome['prior_status'], outcome['prior_resolved_by'],
            )
            return False
        if self._event_store is not None:
            self._event_store.emit(
                EventType.escalation_resolved,
                task_id=record.task_id,
                data={
                    'escalation_id': record.id,
                    'premise': verdict.state.value,
                    'cited_dep': verdict.cited_dep,
                    'current_deps': list(verdict.current_deps),
                    'dep_status': verdict.dep_status,
                    'check_name': verdict.check_name,
                    'category': record.category,
                    'resolution_class': RESOLUTION_CLASS,
                    'level': record.level,
                },
            )
        logger.info(
            'Stale-premise sweep: dismissed L%d %s (%s; cited dep %s); resume requested for task %s',
            record.level, record.id, verdict.state, verdict.cited_dep, record.task_id,
        )
        return True


def _resolution_text(record: Escalation, verdict: PremiseVerdict) -> str:
    clause = _WITHDRAWAL_CLAUSES[verdict.state].format(
        dependent=record.task_id, dep=verdict.cited_dep,
        dep_status=verdict.dep_status, check=verdict.check_name,
    )
    current = ', '.join(verdict.current_deps)
    return (
        f'{RESOLUTION_CLASS}: task {record.task_id} was blocked because dep '
        f'{verdict.cited_dep} was terminal while check {verdict.check_name!r} failed '
        f'on main; that premise is withdrawn: {clause}. Task {record.task_id}\'s '
        f'dependencies now: [{current}]. Dismissed with {RESOLUTION_ACTION}: the harness '
        f're-pends task {record.task_id} unless a live claimant, its status or the '
        're-block guard holds it; once pending, its dependency gate and the '
        'delivered-check gate hold it behind its current dependencies.'
    )
