"""What a start on queued work is built on, and what it waits on, for operators.

The runtime state's ``queued_work`` facet (plans/start-on-queued-work-prd.md
sections 5.2 and 5.6): each edge's built-on attempt and its state, the other
sealed holders of the task's files, and the live attempts it waits on at
merge entry.  :func:`merge_entry_waits` is the one home of the merge-entry
wait rule; the idle workflow reaper reads it too.
"""

from __future__ import annotations

from collections.abc import Collection, Mapping, Sequence
from dataclasses import dataclass
from types import MappingProxyType

from shared.built_on_edge import EdgeKind
from shared.scheduler_state import HolderRoles

from orchestrator.attempt_register import AttemptState, AttemptView
from orchestrator.lock_table import Edge
from orchestrator.workflow_types import WorkflowState

__all__ = ['BuiltOnView', 'QueuedWorkView', 'merge_entry_waits', 'queued_work_view']


@dataclass(frozen=True)
class BuiltOnView:
    """The attempt one edge points at, its kind, and that attempt's state now."""

    task_id: str
    attempt: int
    kind: EdgeKind
    state: AttemptState


@dataclass(frozen=True)
class QueuedWorkView:
    """``sealed_holders`` maps each held key to its sealed holders other than the task."""

    built_on: tuple[BuiltOnView, ...]
    sealed_holders: Mapping[str, tuple[str, ...]]
    merge_entry_wait: tuple[BuiltOnView, ...]


def merge_entry_waits(
    phase: WorkflowState | None, attempts: AttemptView, edges: Sequence[Edge],
) -> tuple[Edge, ...]:
    """The edges a task in *phase* waits on at merge entry: in MERGE, those whose attempt has not ended."""
    if phase is not WorkflowState.MERGE:
        return ()
    return tuple(edge for edge in edges if attempts.state(edge.built_on) is not AttemptState.ENDED)


def queued_work_view(
    task_id: str,
    *,
    phase: WorkflowState | None,
    attempts: AttemptView,
    edges: Sequence[Edge],
    holder_roles: Mapping[str, HolderRoles],
    held_keys: Collection[str],
) -> QueuedWorkView | None:
    """The task's facet, or None when it has no edge, no sealed co-holder and no wait."""

    def view(edge: Edge) -> BuiltOnView:
        return BuiltOnView(
            task_id=edge.built_on.task_id,
            attempt=edge.built_on.serial,
            kind=edge.kind,
            state=attempts.state(edge.built_on),
        )

    built_on = tuple(view(edge) for edge in edges)
    sealed: dict[str, tuple[str, ...]] = {}
    for key in held_keys:
        roles = holder_roles.get(key)
        others = tuple(holder for holder in roles.sealed if holder != task_id) if roles else ()
        if others:
            sealed[key] = others
    wait = tuple(view(edge) for edge in merge_entry_waits(phase, attempts, edges))
    if not (built_on or sealed or wait):
        return None
    return QueuedWorkView(built_on=built_on, sealed_holders=MappingProxyType(sealed), merge_entry_wait=wait)
