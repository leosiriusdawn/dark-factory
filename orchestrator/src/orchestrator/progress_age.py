"""Escalates a held workflow slot whose task has written no runs.db event for longer than its phase's threshold.

It never reads the task's claimant or heartbeat (task 3171): a workflow can be
alive, heartbeating and doing nothing, and that quadrant is the one this module
exists to see.  The thresholds and their measured basis are in OPERATIONS.md
§"A workflow that makes no progress".
"""

from __future__ import annotations

import asyncio
from dataclasses import dataclass
from datetime import datetime

from orchestrator.config import ProgressAgeConfig
from orchestrator.strict_event_reads import TaskEvent
from orchestrator.workflow_types import WorkflowState

_QUEUE_WAIT_PHASES: frozenset[WorkflowState] = frozenset({
    WorkflowState.VERIFY,
    WorkflowState.MERGE,
    WorkflowState.MERGE_DEFERRED,
})


@dataclass(frozen=True)
class HeldSlot:
    """A workflow slot the harness holds: when its permit was granted, and the task running it."""

    started_at: datetime
    task: asyncio.Task


@dataclass(frozen=True)
class SlotEvents:
    """The newest event of a slot's task in this run, and its newest phase_enter."""

    last: TaskEvent | None
    last_phase_enter: TaskEvent | None


@dataclass(frozen=True)
class ProgressAge:
    """How long a held slot's task has gone without recording an event, against its phase's limit."""

    task_id: str
    phase: WorkflowState | None
    last: TaskEvent | None
    measured_from: datetime
    age_secs: float
    threshold_secs: float

    @property
    def breached(self) -> bool:
        return self.age_secs >= self.threshold_secs


def threshold_secs_for(phase: WorkflowState | None, cfg: ProgressAgeConfig) -> float:
    """The seconds without an event a slot in *phase* may go before it is escalated."""
    if phase is WorkflowState.ESCALATED:
        return cfg.escalated_threshold_secs
    if phase in _QUEUE_WAIT_PHASES:
        return cfg.queue_wait_threshold_secs
    return cfg.threshold_secs


def _slot_phase(task_id: str, slot: HeldSlot, phase_enter: TaskEvent | None) -> WorkflowState | None:
    if phase_enter is None or phase_enter.timestamp < slot.started_at:
        return None
    try:
        return WorkflowState(phase_enter.phase)
    except ValueError as exc:
        raise ValueError(f'task {task_id!r} entered unknown phase {phase_enter.phase!r}') from exc


def measure(
    task_id: str,
    slot: HeldSlot,
    events: SlotEvents,
    *,
    resumed_at: datetime | None,
    now: datetime,
    cfg: ProgressAgeConfig,
) -> ProgressAge:
    """The progress age of *slot*: time since its newest event, no earlier than the slot's start or the fleet's resume."""
    floors = [slot.started_at]
    if events.last is not None:
        floors.append(events.last.timestamp)
    if resumed_at is not None:
        floors.append(resumed_at)
    measured_from = max(floors)
    phase = _slot_phase(task_id, slot, events.last_phase_enter)
    return ProgressAge(
        task_id=task_id,
        phase=phase,
        last=events.last,
        measured_from=measured_from,
        age_secs=(now - measured_from).total_seconds(),
        threshold_secs=threshold_secs_for(phase, cfg),
    )
