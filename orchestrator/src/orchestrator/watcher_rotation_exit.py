"""How an escalation-watcher-auto rotation says why it ended, and how that claim is judged.

The producer is the escalation-watcher-auto rotation: it is launched with
``output_schema=WATCHER_EXIT_SCHEMA`` (orchestrator/src/orchestrator/harness.py::Harness._run_watcher_rotation),
so its final act is a CLI-validated ``{exit_reason, digest}`` payload. The
consumer is orchestrator/src/orchestrator/harness.py::Harness._watcher_supervisor_loop,
which parses the payload with ``claimed_exit_reason``, checks a ``drained``
claim against its own read of the queue with ``corroborate_drained_claim``,
and picks the loop arm with ``classify_rotation_exit``.
"""

from __future__ import annotations

from collections.abc import Collection, Sequence
from dataclasses import dataclass
from enum import Enum, StrEnum
from typing import Any

from escalation.categories import EscalationCategory
from escalation.models import Escalation

from orchestrator.born_at_l2 import BornAtL2Alarm

__all__ = [
    'WATCHER_DRAINED_CLAIM_DISPUTED_ALARM',
    'WATCHER_DRAINED_EXIT_STORM_ALARM',
    'WATCHER_EXIT_SCHEMA',
    'WATCHER_SUPERVISOR_ROLE',
    'WATCHER_SUPERVISOR_SENTINEL',
    'DrainCorroboration',
    'DrainVerdict',
    'RotationExit',
    'WatcherExitReason',
    'claimed_exit_reason',
    'classify_rotation_exit',
    'corroborate_drained_claim',
]


class WatcherExitReason(StrEnum):
    DRAINED = 'drained'
    ESCALATION_LIMIT = 'escalation_limit'
    TIME_LIMIT = 'time_limit'
    REARM_STOPPED = 'rearm_stopped'


_EXIT_REASON_MEANINGS: dict[WatcherExitReason, str] = {
    WatcherExitReason.DRAINED: (
        'a fresh drain found no actionable L1, so the rotation ended without arming the wait'
    ),
    WatcherExitReason.ESCALATION_LIMIT: 'the rotation handled ROTATION_ESCALATIONS escalations',
    WatcherExitReason.TIME_LIMIT: 'ROTATION_HOURS elapsed since the rotation started',
    WatcherExitReason.REARM_STOPPED: (
        'the re-arm of the wait for the next L1 was stopped (identical-retry cap or a '
        'STOP directive)'
    ),
}

WATCHER_EXIT_SCHEMA: dict[str, Any] = {
    'type': 'object',
    'required': ['exit_reason', 'digest'],
    'properties': {
        'exit_reason': {
            'type': 'string',
            'enum': [reason.value for reason in WatcherExitReason],
            'description': 'Why this rotation ended. ' + ' '.join(
                f"'{reason.value}': {_EXIT_REASON_MEANINGS[reason]}."
                for reason in WatcherExitReason
            ),
        },
        'digest': {
            'type': 'string',
            'description': "The rotation digest, in the skill's Digest Format.",
        },
    },
    'additionalProperties': False,
}


def claimed_exit_reason(structured_output: object) -> WatcherExitReason | None:
    """The exit reason a rotation's structured output claims; None when unmarked."""
    if not isinstance(structured_output, dict):
        return None
    raw = structured_output.get('exit_reason')
    if not isinstance(raw, str):
        return None
    try:
        return WatcherExitReason(raw)
    except ValueError:
        return None


class DrainVerdict(Enum):
    NOT_CLAIMED = 'not_claimed'
    AGREED = 'agreed'
    DISPUTED = 'disputed'
    LATE_ARRIVAL = 'late_arrival'
    UNVERIFIABLE = 'unverifiable'


@dataclass(frozen=True)
class DrainCorroboration:
    verdict: DrainVerdict
    disputed_ids: tuple[str, ...] = ()


def corroborate_drained_claim(
    claim: WatcherExitReason | None,
    actionable: Sequence[Escalation] | None,
    *,
    actionable_at_launch: Collection[str] | None,
) -> DrainCorroboration:
    """Judge a ``drained`` claim against the supervisor's own actionable-L1 reads.

    *actionable* is the read after the rotation exits; *actionable_at_launch*
    holds the ids of the launch precheck's read, the set the rotation's first
    drain saw.  Either is None when its read failed.  Only an L1 actionable at
    both reads disputes the claim: one that became actionable after launch (a
    new filing, a triage ack gone stale, an amend newer than its ack, a
    covering L2 closed without cascading) is a late arrival.
    """
    if claim is not WatcherExitReason.DRAINED:
        return DrainCorroboration(DrainVerdict.NOT_CLAIMED)
    if actionable is None or actionable_at_launch is None:
        return DrainCorroboration(DrainVerdict.UNVERIFIABLE)
    if not actionable:
        return DrainCorroboration(DrainVerdict.AGREED)
    disputed = tuple(esc.id for esc in actionable if esc.id in actionable_at_launch)
    if disputed:
        return DrainCorroboration(DrainVerdict.DISPUTED, disputed)
    return DrainCorroboration(DrainVerdict.LATE_ARRIVAL)


class RotationExit(Enum):
    UNCLEAN = 'unclean'
    DRAINED = 'drained'
    LATE_ARRIVAL = 'late_arrival'
    DEGENERATE_CLEAN = 'degenerate_clean'
    HEALTHY_CLEAN = 'healthy_clean'


def classify_rotation_exit(
    *,
    clean: bool,
    duration: float,
    healthy_floor_secs: float,
    corroboration: DrainCorroboration,
) -> RotationExit:
    if not clean:
        return RotationExit.UNCLEAN
    if corroboration.verdict is DrainVerdict.AGREED:
        return RotationExit.DRAINED
    if corroboration.verdict is DrainVerdict.LATE_ARRIVAL:
        return RotationExit.LATE_ARRIVAL
    if duration < healthy_floor_secs:
        return RotationExit.DEGENERATE_CLEAN
    return RotationExit.HEALTHY_CLEAN


# Every watcher-supervisor alarm's identity (Harness._WATCHER_OUTAGE_ALARM too); role duplicated in escalation/src/escalation/authority.py::SUPERVISOR_OUTAGE_ROLES.
WATCHER_SUPERVISOR_SENTINEL = '__watcher_supervisor__'
WATCHER_SUPERVISOR_ROLE = 'orchestrator-watcher-supervisor'

WATCHER_DRAINED_CLAIM_DISPUTED_ALARM = BornAtL2Alarm(
    root_cause='watcher_drained_claim_disputed',
    task_id=WATCHER_SUPERVISOR_SENTINEL,
    role=WATCHER_SUPERVISOR_ROLE,
    category=EscalationCategory.DESIGN_CONCERN,
    suggested_action='inspect_watcher_rotation_transcript',
    created_reason='watcher-drained-claim-disputed',
)

WATCHER_DRAINED_EXIT_STORM_ALARM = BornAtL2Alarm(
    root_cause='watcher_drained_exit_storm',
    task_id=WATCHER_SUPERVISOR_SENTINEL,
    role=WATCHER_SUPERVISOR_ROLE,
    category=EscalationCategory.INFRA_ISSUE,
    suggested_action='investigate_watcher_drained_exit_rate',
    created_reason='watcher-drained-exit-storm',
)
