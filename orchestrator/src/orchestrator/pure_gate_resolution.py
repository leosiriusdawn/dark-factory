"""Whether a held pure gate's records ruled it resumed, and the DeterministicRunner run that resume gets.

The run happens at resolution time, not in a slot, and closes the gate or
re-holds it. Rationale: docs/deterministic-runner.md §3 "Resuming a pure gate"
(tasks 3638, 15840).
"""

from __future__ import annotations

import asyncio
from collections.abc import Callable, Mapping, Sequence
from datetime import datetime
from typing import TYPE_CHECKING, Any

from escalation.action_effects import WORKFLOW_RESUME, effect_for
from escalation.models import TERMINAL_STATUSES, Escalation, Severity
from escalation.resolution_events import resolution_event
from shared.task_fields import dependency_ids
from shared.task_metadata import GATE_ESCALATED_AT_KEY, Milestone
from shared.task_statuses import TaskStatus

from orchestrator.dependency_verdict import deps_verdict
from orchestrator.deterministic_runner import DETERMINISTIC_AGENT_ROLE
from orchestrator.scheduler import TaskAssignment

if TYPE_CHECKING:
    from orchestrator.deterministic_runner import DeterministicRunner
    from orchestrator.scheduler import Scheduler
    from orchestrator.workflow import WorkflowOutcome

__all__ = ['is_held_pure_gate', 'resume_resolved_pure_gate', 'resume_ruling']


def is_held_pure_gate(task: Mapping[str, Any]) -> bool:
    """Whether *task* is a blocked pure gate whose gate escalation has been filed."""
    metadata = task.get('metadata')
    return (
        task.get('status') == TaskStatus.BLOCKED
        and isinstance(metadata, dict)
        and metadata.get('task_kind') == 'deterministic'
        and metadata.get('before_done') is None
        and bool(metadata.get('always_escalates'))
        and bool(metadata.get(GATE_ESCALATED_AT_KEY))
    )


def resume_ruling(
    records: Sequence[Escalation], record_by_id: Callable[[str], Escalation | None],
) -> Escalation | None:
    """The record whose ``resume`` is the last word on a gate, else ``None``.

    *records* is every record on the gate's task, whatever its role. An info
    record never gates, so it is ignored, open or closed. ``None`` while any
    other is open. Otherwise the gate's newest own record must have ruled
    ``resume``, and so must the last closed of it and the records filed after
    that ruling: a record filed since means the task was blocked again.

    A ruling is the one the resolve callback received: a record closed by a
    cascade is ruled by its parent, read through *record_by_id*. Raises
    ``ValueError`` when that parent cannot be read.
    """
    gating = [record for record in records if record.severity != Severity.INFO]
    if any(record.status not in TERMINAL_STATUSES for record in gating):
        return None
    own = [record for record in gating if record.agent_role == DETERMINISTIC_AGENT_ROLE]
    newest_own = max(own, key=lambda record: record.timestamp, default=None)
    if newest_own is None or newest_own.resolved_at is None:
        return None
    if not _ruled_resume(newest_own, record_by_id):
        return None
    ruled_at = newest_own.resolved_at
    asked_since = [record for record in gating if record.timestamp > ruled_at]
    last = max([newest_own, *asked_since], key=lambda record: record.resolved_at or '')
    return last if _ruled_resume(last, record_by_id) else None


def _ruled_resume(
    record: Escalation, record_by_id: Callable[[str], Escalation | None],
) -> bool:
    parent_id = record.cascade_parent_id
    parent = record_by_id(parent_id) if parent_id is not None else None
    action = resolution_event(record, parent=parent).effective_action
    effect = effect_for(action, record.level, record.category)
    return effect is not None and effect.workflow_disposition == WORKFLOW_RESUME


async def resume_resolved_pure_gate(
    scheduler: Scheduler,
    runner: DeterministicRunner,
    task_id: str,
    row: dict,
    *,
    now: datetime,
) -> WorkflowOutcome | None:
    """Run *row*'s gate now; ``None`` when it is no held pure gate or dispatch would make it wait.

    The holds mirror ``orchestrator/scheduler.py::Scheduler._eligible_for_dispatch``'s
    ``_deferred_watch_gated``, ``_milestone_time_gated`` and ``_deps_satisfied``.
    """
    if not is_held_pure_gate(row):
        return None
    metadata = row['metadata']
    if _deferred_watch_holds(metadata) or not _milestone_fired(metadata, now):
        return None
    if not await _dependencies_satisfied(scheduler, row):
        return None
    return await runner.run(TaskAssignment(task_id=task_id, task=row, modules=[]))


def _deferred_watch_holds(metadata: dict) -> bool:
    return bool(metadata.get('deferred_watch')) and not metadata.get('trigger_met')


def _milestone_fired(metadata: dict, now: datetime) -> bool:
    raw = metadata.get('milestone')
    if not raw:
        return True
    if not isinstance(raw, dict):
        return False
    try:
        return Milestone.model_validate(raw).fired(metadata.get('milestone_deps_satisfied_at'), now)
    except ValueError:
        return False


async def _dependencies_satisfied(scheduler: Scheduler, row: dict) -> bool:
    """``deps_verdict`` with empty caches, so an external or delivered-check dependency waits."""
    dep_ids = dependency_ids(row)
    deps = await asyncio.gather(*(scheduler.get_task(dep_id) for dep_id in dep_ids))
    tasks_by_id = {
        dep_id: dep for dep_id, dep in zip(dep_ids, deps, strict=True) if dep is not None
    }
    status_map = {dep_id: str(dep.get('status')) for dep_id, dep in tasks_by_id.items()}
    return deps_verdict(
        row, status_map, tasks_by_id, external_status_cache={}, delivered_check_cache={},
    ).satisfied
