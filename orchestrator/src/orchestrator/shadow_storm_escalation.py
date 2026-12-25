"""The shadow-eval storm escalation, from its filing to the answer to its resolution.

The coordinator (``shadow_eval.py::ShadowCoordinator``) pauses shadow eval
when a storm guard trips and hands the trip to its escalation sink. This
module holds both ends of that escalation:
- filing: :func:`storm_escalator` files one open L1 per project under
  :func:`storm_sentinel`, and its detail ends with :data:`STORM_LIFT_ACT`,
  the act that lifts the pause;
- answering: :func:`is_storm_record` identifies that L1 when it closes, and
  :func:`answer_storm_resolution` applies the resolution's policy to the
  record's resolve-callback event. Only an explicit action 'resume' lifts the
  pause, a cascade member answers with the action its parent L2 stated (the
  event carries it), and the outcome is appended to the record.

Imports point downward only: the coordinator, the sentinel filer and the
escalation package. ``shadow_wiring.py`` binds :func:`storm_escalator` into
the coordinator's deps, and the harness calls the answer when the record
closes. Design: ``plans/live-shadow-eval-prd.md`` decision 10 (task 7528).
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from enum import StrEnum
from typing import TYPE_CHECKING

from escalation.categories import EscalationCategory

from orchestrator.sentinel_l1 import SENTINEL_L1_ROLE, SentinelL1, file_sentinel_l1
from orchestrator.shadow_storm_policy import StormTrip

if TYPE_CHECKING:
    from escalation.models import Escalation, ResolutionEvent
    from escalation.queue import EscalationQueue

    from orchestrator.run_store import ShadowStormRecord
    from orchestrator.shadow_eval import ShadowCoordinator

logger = logging.getLogger(__name__)

__all__ = [
    'STORM_LIFT_ACT',
    'STORM_RESUME_ACTION',
    'StormAnswer',
    'StormAnswerOutcome',
    'answer_storm_resolution',
    'is_storm_record',
    'storm_escalator',
    'storm_sentinel',
]

STORM_RESUME_ACTION = 'resume'
"""The one resolution_action that lifts a storm pause."""

STORM_LIFT_ACT = (
    "To lift this pause, resolve this escalation with action='resume' (resolve_issue): "
    'that lifts the pause and restarts every storm window. resolve_issue without an '
    "action counts as 'resume'. To end the campaign with shadow eval left paused, resolve "
    "with action='close_only'; any action other than 'resume' leaves the pause standing. "
    'Nothing resumes it automatically, and if the condition still holds after a resume, '
    'shadow eval pauses again and files a new escalation.'
)
"""The act that lifts a storm pause, appended to every storm escalation's detail."""


def storm_sentinel(project_id: str) -> str:
    """The task_id every storm escalation for *project_id* is filed under."""
    return f'shadow-eval-storm-{project_id}'


def is_storm_record(record: Escalation) -> bool:
    """Whether *record* is an L1 :func:`storm_escalator` filed; one queue serves one project."""
    return (
        record.category == EscalationCategory.SHADOW_EVAL_STORM
        and record.agent_role == SENTINEL_L1_ROLE
    )


def storm_escalator(
    queue: EscalationQueue | None, project_id: str,
) -> Callable[[StormTrip], Awaitable[None]]:
    """The coordinator's storm sink: one open L1 per project until it is resolved."""
    sentinel = storm_sentinel(project_id)

    async def escalate(trip: StormTrip) -> None:
        await asyncio.to_thread(file_sentinel_l1, queue, _storm_l1(sentinel, trip))

    return escalate


def _storm_l1(sentinel: str, trip: StormTrip) -> SentinelL1:
    return SentinelL1(
        sentinel=sentinel,
        category=EscalationCategory.SHADOW_EVAL_STORM,
        summary=f'Shadow eval paused: the {trip.cause.value} guard tripped',
        detail=f'{trip.detail}\n\n{STORM_LIFT_ACT}',
        suggested_action='investigate_shadow_storm',
    )


class StormAnswerOutcome(StrEnum):
    """What answering a storm escalation's resolution did to the pause."""

    LIFTED = 'lifted'
    NO_PAUSE = 'no_pause'
    LIFT_FAILED = 'lift_failed'
    PAUSE_KEPT = 'pause_kept'
    NO_COORDINATOR = 'no_coordinator'
    STILL_OPEN = 'still_open'


@dataclass(frozen=True)
class StormAnswer:
    outcome: StormAnswerOutcome
    note: str


_UNATTRIBUTED = 'unattributed'
"""Who a lift is attributed to when the resolved record names nobody."""


async def answer_storm_resolution(
    event: ResolutionEvent,
    *,
    coordinator: ShadowCoordinator | None,
    queue: EscalationQueue | None,
) -> StormAnswer:
    """Answer a storm escalation's resolve-callback *event*: only an explicit action 'resume' lifts the pause.

    The explicit action is the one the event's ruling record stated: the
    record's own, or for a cascade member its parent L2's. A lift is
    attributed to the record's resolver, which a cascade member shares with
    its parent. A close with no stated action never lifts, so an in-process
    sweep cannot resume shadow eval. The outcome, a failed lift included, is
    appended to the record's resolution; a parked record, still open, is
    left untouched.
    """
    record = event.record
    if event.kind == 'parked':
        answer = StormAnswer(StormAnswerOutcome.STILL_OPEN, '')
        logger.info('shadow storm: %s is still open; nothing to answer', record.id)
        return answer
    action = event.effective_action if event.action_stated else None
    if action != STORM_RESUME_ACTION:
        answer = StormAnswer(StormAnswerOutcome.PAUSE_KEPT, _pause_kept_note(action))
    elif coordinator is None:
        answer = StormAnswer(StormAnswerOutcome.NO_COORDINATOR, _NO_COORDINATOR_NOTE)
    else:
        lifted_by = record.resolved_by or _UNATTRIBUTED
        answer = await _lift(coordinator, lifted_by, record.id)
    logger.info('shadow storm: answered %s: %s', record.id, answer.outcome.value)
    await _append_note(queue, record.id, answer.note)
    return answer


async def _lift(coordinator: ShadowCoordinator, lifted_by: str, escalation_id: str) -> StormAnswer:
    """Lift the pause through the live coordinator; a failed lift is an answer too, never a raise."""
    try:
        cleared = await coordinator.resume(lifted_by=lifted_by, escalation_id=escalation_id)
    except Exception as exc:
        logger.error(
            'shadow storm: the resume answering %s failed; the pause stands',
            escalation_id, exc_info=True,
        )
        return StormAnswer(StormAnswerOutcome.LIFT_FAILED, _lift_failed_note(exc))
    if cleared is None:
        return StormAnswer(StormAnswerOutcome.NO_PAUSE, _NO_PAUSE_NOTE)
    return StormAnswer(StormAnswerOutcome.LIFTED, _lifted_note(lifted_by, cleared))


_NO_PAUSE_NOTE = (
    f"Shadow eval storm: action {STORM_RESUME_ACTION!r} found no pause standing; nothing was lifted."
)
_NO_COORDINATOR_NOTE = (
    f"Shadow eval storm: action {STORM_RESUME_ACTION!r} was not applied, because no shadow "
    'coordinator is running; the pause stands.'
)


def _lift_failed_note(exc: Exception) -> str:
    return (
        f'Shadow eval storm: action {STORM_RESUME_ACTION!r} failed '
        f'({type(exc).__name__}: {exc}); the pause stands.'
    )


def _pause_kept_note(action: str | None) -> str:
    how = 'with no recorded action' if action is None else f'with action {action!r}'
    return (
        f'Shadow eval storm: resolved {how}, so the pause stands; '
        f'only action {STORM_RESUME_ACTION!r} lifts it.'
    )


def _lifted_note(lifted_by: str, cleared: ShadowStormRecord) -> str:
    cause = cleared.cause.value if cleared.cause is not None else 'unknown'
    paused_at = cleared.paused_at.isoformat() if cleared.paused_at is not None else 'unknown'
    return (
        f'Shadow eval storm pause lifted by {lifted_by}: cleared the {cause} pause from '
        f'{paused_at}; every storm window restarts now. Cleared detail: {cleared.detail}'
    )


async def _append_note(queue: EscalationQueue | None, escalation_id: str, note: str) -> None:
    """Append *note* to the closed record's resolution; best-effort, never raises."""
    if queue is None:
        return
    try:
        await asyncio.to_thread(
            queue.patch_resolution_metadata, escalation_id, append_to_resolution=note,
        )
    except Exception:
        logger.warning(
            'shadow storm: could not note the answer on %s', escalation_id, exc_info=True,
        )
