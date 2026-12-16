"""The release-and-retry vocabulary of ``orchestrator/src/orchestrator/harness.py::Harness.evict_workflow`` (task 5153).

The idle-workflow reaper and the operator's ``evict_workflow`` tool share it.
An eviction writes a non-terminal target status first (``pending`` to
re-dispatch, ``infra-hold`` to park the task reversibly), then clears the slot
by a soft cancel, a hard cancel or a force-release. It never writes a terminal
status, because ``done`` and ``cancelled`` are absorbing.
"""

from __future__ import annotations

import enum
from dataclasses import dataclass
from typing import Any

from escalation.categories import EscalationCategory
from escalation.models import Escalation
from shared.task_statuses import TaskStatus

from orchestrator.slot_lease import SuspendedTask, await_listing, culprit

__all__ = [
    'EvictionCause',
    'EvictionRefusal',
    'EvictionResult',
    'EvictionStage',
    'EvictionTarget',
    'evicted_slot_escalation',
    'parks_for_a_human',
    'wedged_l1_due',
]


class EvictionTarget(enum.StrEnum):
    """The status an eviction writes before it clears the slot."""

    RETRY = TaskStatus.PENDING.value
    HOLD = TaskStatus.INFRA_HOLD.value


class EvictionCause(enum.StrEnum):
    """Who evicted; also the hard-cancel reason recorded on the slot's report."""

    IDLE = 'idle_eviction'
    OPERATOR = 'operator_eviction'


class EvictionStage(enum.StrEnum):
    """The stage that cleared the slot."""

    SOFT = 'soft'
    HARD = 'hard'
    FORCED = 'forced'


class EvictionRefusal(enum.StrEnum):
    """Why an eviction did nothing."""

    NO_LIVE_WORKFLOW = 'no_live_workflow'
    STATUS_NOT_IN_PROGRESS = 'status_not_in_progress'
    STATUS_WRITE_REJECTED = 'status_write_rejected'
    INVALID_TARGET = 'invalid_target'


@dataclass(frozen=True)
class EvictionResult:
    """What one eviction did, or why it refused."""

    task_id: str
    evicted: bool
    target: EvictionTarget | None
    cause: EvictionCause | None
    cleared_by: EvictionStage | None
    modules: tuple[str, ...]
    refusal: EvictionRefusal | None
    observed_status: str | None
    stuck: tuple[SuspendedTask, ...]

    @classmethod
    def refused(
        cls, task_id: str, refusal: EvictionRefusal, *, observed_status: str | None = None
    ) -> EvictionResult:
        return cls(
            task_id=task_id,
            evicted=False,
            target=None,
            cause=None,
            cleared_by=None,
            modules=(),
            refusal=refusal,
            observed_status=observed_status,
            stuck=(),
        )

    @property
    def culprit(self) -> str | None:
        """``<task name> at <frame>`` for the await holding the slot, or None with no stuck tasks."""
        if not self.stuck:
            return None
        blamed = culprit(self.stuck)
        return f'{blamed.name} at {blamed.culprit_frame}'

    def as_dict(self) -> dict[str, Any]:
        """The MCP wire shape: enum members as their values, None kept."""
        return {
            'task_id': self.task_id,
            'evicted': self.evicted,
            'target': _value(self.target),
            'cleared_by': _value(self.cleared_by),
            'modules': list(self.modules),
            'refusal': _value(self.refusal),
            'observed_status': self.observed_status,
            'culprit': self.culprit,
        }


def _value(member: enum.StrEnum | None) -> str | None:
    return None if member is None else member.value


def parks_for_a_human(target: EvictionTarget | None, cause: EvictionCause | None) -> bool:
    """True when the eviction parks the task where only a resolved escalation re-pends it: the idle reaper's HOLD.

    Known once the target is written, before the slot is cleared, so the
    harness files that L1 first: a stop during the clear's graces must not
    leave an 'infra-hold' row with no escalation to lift it.
    """
    return target is EvictionTarget.HOLD and cause is EvictionCause.IDLE


def wedged_l1_due(result: EvictionResult) -> bool:
    """True when the eviction needs a human: the slot ignored every cancel, or the idle reaper parked the task."""
    if not result.evicted:
        return False
    if result.cleared_by is EvictionStage.FORCED:
        return True
    return parks_for_a_human(result.target, result.cause)


def evicted_slot_escalation(
    *,
    escalation_id: str,
    result: EvictionResult,
    cause: EvictionCause,
    idle_secs: float | None,
    filing_claimant_run_id: str | None,
) -> Escalation:
    """The ``workflow_slot_wedged`` L1 for an eviction :func:`wedged_l1_due` flags, on the real task id.

    A *result* with no ``cleared_by`` is the one :func:`parks_for_a_human`
    files before the slot is cleared; its text says so rather than naming a
    stage.
    """
    task_id = result.task_id
    target = _value(result.target)
    stage = _value(result.cleared_by)
    modules = list(result.modules)
    if stage is None:
        cleared = f'slot being cleared, {len(modules)} module lock(s) to release'
        cleared_detail = (
            'This escalation was filed before the slot was cleared, so it names '
            'no clearing stage; the workflow_evicted event records it.'
        )
    else:
        cleared = f'slot cleared by the {stage} stage, {len(modules)} module lock(s) released'
        cleared_detail = f'The {stage!r} stage cleared it.'
    idle = 'unknown' if idle_secs is None else f'{idle_secs:.0f}s'
    culprit_line = result.culprit or 'none (no suspended slot task)'
    listing = await_listing(result.stuck) if result.stuck else '(no slot task listed)'
    return Escalation(
        id=escalation_id,
        task_id=task_id,
        agent_role='orchestrator',
        severity='blocking',
        category=EscalationCategory.WORKFLOW_SLOT_WEDGED,
        summary=(
            f'Workflow for task {task_id} evicted ({cause.value}) to {target}; '
            f'{cleared}'
        )[:200],
        detail=(
            f'Culprit: {culprit_line}\n\n'
            f'Task {task_id} was evicted by {cause.value} after {idle} without '
            f'progress. Its row was written {target!r} before the slot was cleared. '
            f'{cleared_detail} No terminal status was written.\n\n'
            f'Modules held at eviction: {modules}\n\n'
            f'Every task of the slot, with the awaits it was suspended in '
            f'(outermost first):\n{listing}\n\n'
            f'Find why the task made no progress, and if the slot was forced, why '
            f'the Culprit await ignores cancellation. Resolving this escalation '
            f're-pends an infra-held task.\n'
        ),
        suggested_action='investigate_wedged_workflow',
        level=1,
        filing_claimant_run_id=filing_claimant_run_id,
    )
