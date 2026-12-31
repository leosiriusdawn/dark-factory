"""The production shapes of a ``train_merged`` landing row, for tests.

Imported by bare module name (``from _train_landing_events import ...``),
like ``_shadow_coordinator_doubles`` -- ``orchestrator/tests/`` has no ``__init__.py``.
"""
from __future__ import annotations

from collections.abc import Sequence

from shared.train_merged import TrainLandingKind

from orchestrator.event_store import EventStore, EventType, emit_train_merged

_BASE_SHA = 'b' * 40


def emit_coalesced_train_landing(
    events: EventStore,
    *,
    tip: str,
    members: Sequence[str],
    sha: str,
    train_id: str = 'coalesce-train-0001',
) -> None:
    """The union landing row orchestrator/src/orchestrator/merge_lane/worker.py::_do_train_merge writes after a train advances main."""
    emit_train_merged(
        events,
        task_id=tip,
        train_id=train_id,
        member_task_ids=members,
        merge_commit_sha=sha,
        kind=TrainLandingKind.UNION,
        base_sha=_BASE_SHA,
    )


def emit_attributed_train_landing(
    events: EventStore,
    *,
    task_id: str,
    sha: str,
    train_id: str = 'train-attributed-0001',
) -> None:
    """The solo-passer row orchestrator/src/orchestrator/workflow.py::TaskWorkflow._attribute_train_failure writes."""
    emit_train_merged(
        events,
        task_id=task_id,
        train_id=train_id,
        member_task_ids=[task_id],
        merge_commit_sha=sha,
        kind=TrainLandingKind.ATTRIBUTED,
    )


def emit_legacy_attributed_train_landing(
    events: EventStore,
    *,
    task_id: str,
    sha: str,
    train_id: str = 'train-attributed-0001',
) -> None:
    """The solo-passer row an orchestrator deployed before task 8597 writes."""
    events.emit(
        EventType.train_merged,
        task_id=task_id,
        phase='merge',
        data={'train_id': train_id, 'verdict': 'attributed', 'merge_sha': sha},
    )
