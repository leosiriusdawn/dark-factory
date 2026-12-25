"""The two production shapes of a ``train_merged`` landing row, for tests.

Imported by bare module name (``from _train_landing_events import ...``),
like ``_shadow_coordinator_doubles`` -- ``orchestrator/tests/`` has no ``__init__.py``.
"""
from __future__ import annotations

from collections.abc import Sequence

from orchestrator.event_store import EventStore, EventType

_BASE_SHA = 'b' * 40


def emit_coalesced_train_landing(
    events: EventStore,
    *,
    tip: str,
    members: Sequence[str],
    sha: str,
    train_id: str = 'coalesce-train-0001',
) -> None:
    """The union landing row orchestrator/src/orchestrator/merge_lane/worker.py::_emit_train_event writes after a train advances main."""
    events.emit(
        EventType.train_merged,
        task_id=tip,
        phase='merge',
        data={
            'train_id': train_id,
            'member_task_ids': list(members),
            'merge_commit_sha': sha,
            'base_sha': _BASE_SHA,
        },
    )


def emit_attributed_train_landing(
    events: EventStore,
    *,
    task_id: str,
    sha: str,
    train_id: str = 'train-attributed-0001',
) -> None:
    """The solo-passer row orchestrator/src/orchestrator/workflow.py::TaskWorkflow._attribute_train_failure writes."""
    events.emit(
        EventType.train_merged,
        task_id=task_id,
        phase='merge',
        data={'train_id': train_id, 'verdict': 'attributed', 'merge_sha': sha},
    )
