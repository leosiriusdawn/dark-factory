"""The scheduler's decision of whether, and on what attempts, a pending task may start on queued work.

``plans/start-on-queued-work-prd.md`` sections 5.3 and 5.4.  The scheduler
gathers the facts at its claim and its read step and passes them in as frozen
values; this module decides, and holds no scheduler state.
"""

from __future__ import annotations

from collections.abc import Callable, Collection, Mapping
from dataclasses import dataclass
from enum import StrEnum
from typing import Any

from shared.built_on_edge import EdgeKind
from shared.task_fields import train_id

from orchestrator.attempt_register import AttemptId, AttemptState
from orchestrator.delivered_checks import ChecksAtCommit
from orchestrator.lock_table import Edge

__all__ = [
    'BuiltOnPlan',
    'ClaimFacts',
    'PlannedEdge',
    'QueuedWorkRefusal',
    'SealedHolder',
    'UnfinishedDependency',
    'dependency_start_refusal',
    'plan_built_on',
]


class QueuedWorkRefusal(StrEnum):
    """Why a pending task did not start on queued work."""

    DEPENDENCY_NOT_SEALED = 'dependency_not_sealed'
    DEPENDENCY_SCRIPT_CHECK = 'dependency_script_check'
    DEPENDENCY_CHECK_FAILED = 'dependency_check_failed'
    DEPENDENCY_CHECK_UNREAD = 'dependency_check_unread'
    NOT_CODE_TASK = 'not_code_task'
    HAS_MILESTONE = 'has_milestone'
    TRAIN_MEMBER = 'train_member'
    BUILT_ON_REQUESTER = 'built_on_requester'
    HOLDS_KEYS = 'holds_keys'
    STORM_ESCAPE = 'storm_escape'
    REMEMBERED_REFUSAL = 'remembered_refusal'


@dataclass(frozen=True)
class PlannedEdge:
    built_on: AttemptId
    kind: EdgeKind


@dataclass(frozen=True)
class BuiltOnPlan:
    """The attempts a start is built on, ordered by attempt; an ordinary start is built on none."""

    edges: tuple[PlannedEdge, ...] = ()

    @property
    def ordinary(self) -> bool:
        return not self.edges

    @property
    def attempts(self) -> frozenset[AttemptId]:
        return frozenset(edge.built_on for edge in self.edges)

    def edges_from(self, attempt: AttemptId) -> tuple[Edge, ...]:
        return tuple(Edge(attempt, edge.built_on, edge.kind) for edge in self.edges)


@dataclass(frozen=True)
class SealedHolder:
    """A sealed holder of a requested key that refuses a start not built on it."""

    attempt: AttemptId
    leads_to_requester: bool


@dataclass(frozen=True)
class UnfinishedDependency:
    """An unfinished dependency of the requester, with its live attempt and that attempt's state, if any."""

    task_id: str
    attempt: AttemptId | None
    state: AttemptState | None
    leads_to_requester: bool


@dataclass(frozen=True)
class ClaimFacts:
    """What the scheduler knows about one pending task at its claim."""

    requester: str
    sealed_holders: tuple[SealedHolder, ...] = ()
    dependencies: tuple[UnfinishedDependency, ...] = ()
    holds_keys: bool = False
    train_member: bool = False
    escaped: bool = False

    def __post_init__(self) -> None:
        named = [holder.attempt.task_id for holder in self.sealed_holders]
        named += [dependency.task_id for dependency in self.dependencies]
        if self.requester in named:
            raise ValueError(f'task {self.requester!r} cannot be built on its own attempt')


def plan_built_on(
    facts: ClaimFacts,
    *,
    remembered: Callable[[frozenset[AttemptId]], bool] = lambda _attempts: False,
) -> BuiltOnPlan | QueuedWorkRefusal:
    """What *facts.requester*'s start is built on, or why it may not start on queued work.

    Each unfinished dependency must be sealed, and gets a DEPENDENCY edge;
    each other sealed holder gets a LOCK edge.  Nothing it is built on may
    lead back to it (invariant 14).  A start built on anything is refused for
    a train member, a task already holding keys, an escaped task, and a set
    of attempts *remembered* as refused; an ordinary start never is.
    """
    if any(dependency.state is not AttemptState.SEALED for dependency in facts.dependencies):
        return QueuedWorkRefusal.DEPENDENCY_NOT_SEALED
    if any(holder.leads_to_requester for holder in facts.sealed_holders) or any(
        dependency.leads_to_requester for dependency in facts.dependencies
    ):
        return QueuedWorkRefusal.BUILT_ON_REQUESTER
    kinds = {holder.attempt: EdgeKind.LOCK for holder in facts.sealed_holders}
    kinds.update({
        dependency.attempt: EdgeKind.DEPENDENCY
        for dependency in facts.dependencies
        if dependency.attempt is not None
    })
    plan = BuiltOnPlan(tuple(PlannedEdge(attempt, kinds[attempt]) for attempt in sorted(kinds)))
    if plan.ordinary:
        return plan
    if facts.train_member:
        return QueuedWorkRefusal.TRAIN_MEMBER
    if facts.holds_keys:
        return QueuedWorkRefusal.HOLDS_KEYS
    if facts.escaped:
        return QueuedWorkRefusal.STORM_ESCAPE
    if remembered(plan.attempts):
        return QueuedWorkRefusal.REMEMBERED_REFUSAL
    return plan


def dependency_start_refusal(
    task: Mapping[str, Any],
    sealed_dependencies: Collection[str],
    tip_checks: Mapping[str, ChecksAtCommit],
    *,
    deterministic: bool,
) -> QueuedWorkRefusal | None:
    """Why *task* may not start on its *sealed_dependencies*, or None when it may (PRD 5.3, 5.4).

    It must be a code task with no milestone outside any train, and every
    sealed dependency's checks must read PASSED at its branch tip in
    *tip_checks*.  First match wins.
    """
    if deterministic:
        return QueuedWorkRefusal.NOT_CODE_TASK
    if (task.get('metadata') or {}).get('milestone'):
        return QueuedWorkRefusal.HAS_MILESTONE
    if train_id(task) is not None:
        return QueuedWorkRefusal.TRAIN_MEMBER
    verdicts = [tip_checks.get(dependency) for dependency in sealed_dependencies]
    if ChecksAtCommit.SCRIPT_KIND in verdicts:
        return QueuedWorkRefusal.DEPENDENCY_SCRIPT_CHECK
    if ChecksAtCommit.FAILED in verdicts:
        return QueuedWorkRefusal.DEPENDENCY_CHECK_FAILED
    if any(verdict is not ChecksAtCommit.PASSED for verdict in verdicts):
        return QueuedWorkRefusal.DEPENDENCY_CHECK_UNREAD
    return None
