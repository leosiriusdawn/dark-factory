"""What a start on queued work is built on, and what it waits on, for operators.

The runtime state's ``queued_work`` facet (plans/start-on-queued-work-prd.md
sections 5.2 and 5.6): each edge's built-on attempt and its state, the other
sealed holders of the task's files, and the live attempts it waits on at
merge entry.  :func:`merge_entry_waits` is the one home of the merge-entry
wait rule; the idle workflow reaper reads it too.

:func:`queued_work_lookup` builds the per-task lookup the runtime snapshot
calls.  That snapshot is served by a sync MCP tool, which runs on a worker
thread while the event loop acquires and releases locks, so the lock table's
two views are read through :func:`read_lock_views`, which retries a read
that a concurrent mutation broke.
"""

from __future__ import annotations

import logging
from collections.abc import Callable, Collection, Mapping, Sequence
from dataclasses import dataclass
from types import MappingProxyType
from typing import Protocol

from shared.built_on_edge import EdgeKind
from shared.scheduler_state import HolderRoles

from orchestrator.attempt_register import AttemptState, AttemptView
from orchestrator.lock_table import Edge
from orchestrator.workflow_types import WorkflowState

__all__ = [
    'BuiltOnView',
    'LockTableViews',
    'LockViews',
    'QueuedWorkView',
    'merge_entry_waits',
    'queued_work_lookup',
    'queued_work_view',
    'read_lock_views',
]

logger = logging.getLogger(__name__)

LOCK_VIEW_READ_TRIES = 3
"""How many times :func:`read_lock_views` tries before it gives up."""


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


class LockTableViews(Protocol):
    """The two lock-table reads the facet needs (``ModuleLockTable`` provides both)."""

    def snapshot_holder_roles(self) -> Mapping[str, tuple[tuple[str, ...], tuple[str, ...]]]: ...

    def snapshot_held_by_task(self) -> Mapping[str, tuple[str, ...]]: ...


@dataclass(frozen=True)
class LockViews:
    """Each held key's holder roles, and each holding task's keys: all the facet reads of the lock table."""

    holder_roles: Mapping[str, HolderRoles]
    held_by_task: Mapping[str, tuple[str, ...]]


def read_lock_views(lock_table: LockTableViews, *, tries: int = LOCK_VIEW_READ_TRIES) -> LockViews | None:
    """The lock table's two views, or None when every try was broken by a concurrent mutation.

    Off the event loop a lock acquired or released mid-read raises
    ``RuntimeError`` (a dict or set changed size during iteration); the read
    is retried, and after *tries* failures the caller shows no facet.
    """
    last: RuntimeError | None = None
    for _ in range(tries):
        try:
            roles = lock_table.snapshot_holder_roles()
            held = lock_table.snapshot_held_by_task()
        except RuntimeError as exc:
            last = exc
            continue
        return LockViews(
            holder_roles=MappingProxyType(
                {key: HolderRoles(writers=writers, sealed=sealed) for key, (writers, sealed) in roles.items()},
            ),
            held_by_task=MappingProxyType(dict(held)),
        )
    logger.warning('queued_work: lock table views unreadable after %d tries: %s', tries, last)
    return None


def queued_work_lookup(
    lock_table: LockTableViews,
    *,
    attempts: AttemptView,
    built_on_of: Callable[[str], Sequence[Edge]],
    phase_of: Callable[[str], WorkflowState | None],
) -> Callable[[str], QueuedWorkView | None] | None:
    """Each task's facet by its id, from one read of the lock table; None when that read failed."""
    views = read_lock_views(lock_table)
    if views is None:
        return None

    def lookup(task_id: str) -> QueuedWorkView | None:
        return queued_work_view(
            task_id,
            phase=phase_of(task_id),
            attempts=attempts,
            edges=built_on_of(task_id),
            holder_roles=views.holder_roles,
            held_keys=views.held_by_task.get(task_id, ()),
        )

    return lookup
