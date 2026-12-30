"""The starvation watchdog's predicate and its filing text.

The predicate (plans/scheduler-dispatch-scoring-and-lock-layer-prd.md C4, as
retuned by esc-4851-3): a task is starving only when it has BOTH a durable
eligibility age past its gate's floor AND a stuck signal observed while it was
a dispatch candidate.  Age alone is what every task in a deep backlog has, so
age alone never fires.

- ``dual`` — top-candidate skips >= ``skip_threshold`` and age >= ``idle_secs``.
- ``lock_refused`` — lock refusals >= ``skip_threshold`` and age >=
  ``idle_only_secs``.  A refusal is a scan in which the task was refused its
  locks while a LOWER-ranked candidate dispatched, so priority does not explain
  the wait.  A task the scan never reaches accrues none.
- ``park_blocked`` — the task's live park has a module held by another task,
  and the park is at least ``park_blocked_age_secs`` old.  It takes precedence:
  a task parked behind a holder is never routed to a pinning gate.
- ``heal_blocked_by_merge_waiter`` — a main-health fix's live park waits on a
  holder whose merge request waits, undecided, in a halted merge lane, and the
  park is at least ``heal_blocked_by_merge_waiter_age_secs`` old (task 12013).
  That wait cannot end on its own, so it precedes ``park_blocked``.

This module owns the predicate and the text; ``Scheduler`` gathers the facts
(the durable counts live in ``starvation_state.py``) and delivers the
consequence (event, pin, escalation).
"""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from enum import StrEnum
from typing import assert_never

from shared.pin_vocab import OverrideSource
from shared.scheduler_overrides import OverrideRow

from orchestrator.config import StarvationWatchdogConfig
from orchestrator.pin_reservation import Blocker

STARVATION_WATCHDOG_ROLE = 'orchestrator-starvation-watchdog'
# Grep anchor leading every watchdog summary; tests and classifiers key on it.
STARVATION_WATCHDOG_MARKER = 'STARVATION_WATCHDOG'
AUTO_PIN_CAP_SENTINEL = '__starvation_auto_pin_cap__'
_SUMMARY_LIMIT = 200


class StarvationGate(StrEnum):
    DUAL = 'dual'
    LOCK_REFUSED = 'lock_refused'
    PARK_BLOCKED = 'park_blocked'
    HEAL_BLOCKED_BY_MERGE_WAITER = 'heal_blocked_by_merge_waiter'

    @property
    def pins(self) -> bool:
        """Whether a firing earns an auto-pin; a parked task needs its holder to finish."""
        return self in (StarvationGate.DUAL, StarvationGate.LOCK_REFUSED)

    @property
    def escalation_level(self) -> int:
        """L0 info trail for a pinning gate; L1 when only a human or the holder can help."""
        return 0 if self.pins else 1


class StarvationDisposition(StrEnum):
    AUTO_PINNED = 'auto_pinned'
    OPERATOR_OVERRIDE = 'operator_override'
    CAP_REACHED = 'cap_reached'
    ESCALATED_L1 = 'escalated_l1'
    MAIN_HEALTH_FIX_PIN = 'main_health_fix_pin'


@dataclass(frozen=True)
class ParkBlock:
    blocking_holder: str
    blocking_module: str
    park_age_secs: float


@dataclass(frozen=True)
class HaltedLaneWaiter:
    """A lock holder whose merge request waits, undecided, in a halted merge lane."""

    task_id: str
    request_id: str
    lane: str

    def as_payload(self) -> dict[str, str]:
        return {'task_id': self.task_id, 'request_id': self.request_id, 'lane': self.lane}


@dataclass(frozen=True)
class CandidateFacts:
    task_id: str
    eligible_age_secs: float
    skip_count: int
    lock_refusals: int
    park_block: ParkBlock | None
    # Filled only for a main-health fix with a park: its holders waiting in a halted lane.
    heal_blocked_by: tuple[HaltedLaneWaiter, ...] = ()


@dataclass(frozen=True)
class Finding:
    facts: CandidateFacts
    gate: StarvationGate
    blockers: tuple[Blocker, ...]


@dataclass(frozen=True)
class PinOutcome:
    """The pin consequence of one finding, and the task's override row after it.

    ``disposition`` is None only when no consequence was attempted (no
    override store is wired).
    """

    disposition: StarvationDisposition | None
    pin_order: int | None = None
    source: OverrideSource | None = None

    @classmethod
    def of_row(cls, disposition: StarvationDisposition | None, row: OverrideRow | None) -> PinOutcome:
        if row is None:
            return cls(disposition)
        return cls(disposition, pin_order=row.pin_order, source=row.source)

    @classmethod
    def of_standing_row(cls, row: OverrideRow) -> PinOutcome:
        """The outcome for a pin-gate finding whose task already has *row*: its owner's, never written."""
        match row.source:
            case OverrideSource.STARVATION_WATCHDOG:
                disposition = StarvationDisposition.AUTO_PINNED
            case OverrideSource.OPERATOR:
                disposition = StarvationDisposition.OPERATOR_OVERRIDE
            case OverrideSource.MAIN_HEALTH_FIX:
                disposition = StarvationDisposition.MAIN_HEALTH_FIX_PIN
            case _:
                assert_never(row.source)
        return cls.of_row(disposition, row)

    @property
    def auto_pinned(self) -> bool:
        return self.source is OverrideSource.STARVATION_WATCHDOG

    def as_payload(self) -> dict[str, object]:
        return {
            'auto_pinned': self.auto_pinned,
            'pin_order': self.pin_order,
            'source': None if self.source is None else self.source.value,
            'disposition': None if self.disposition is None else self.disposition.value,
        }


def classify(facts: CandidateFacts, cfg: StarvationWatchdogConfig) -> StarvationGate | None:
    if facts.park_block is not None:
        park_age = facts.park_block.park_age_secs
        if facts.heal_blocked_by and park_age >= cfg.heal_blocked_by_merge_waiter_age_secs:
            return StarvationGate.HEAL_BLOCKED_BY_MERGE_WAITER
        if park_age >= cfg.park_blocked_age_secs:
            return StarvationGate.PARK_BLOCKED
        return None
    age = facts.eligible_age_secs
    if facts.skip_count >= cfg.skip_threshold and age >= cfg.idle_secs:
        return StarvationGate.DUAL
    if facts.lock_refusals >= cfg.skip_threshold and age >= cfg.idle_only_secs:
        return StarvationGate.LOCK_REFUSED
    return None


def _hours(secs: float) -> str:
    return f'{secs / 3600:.1f}h'


def _first_blocker(blockers: Sequence[Blocker]) -> str:
    if not blockers:
        return 'no live blocker recorded'
    first = blockers[0]
    return f'{first.kind.value} by task {first.owner}'


def _blocker_lines(blockers: Sequence[Blocker]) -> str:
    if not blockers:
        return '  (none: the lock table shows no holder or park on its modules now)'
    return '\n'.join(f'  - {b.module}: {b.kind.value} by task {b.owner}' for b in blockers)


def _heal_blocked_text(
    facts: CandidateFacts, cfg: StarvationWatchdogConfig, head: str, tail: str,
) -> tuple[str, str]:
    park = facts.park_block
    assert park is not None and facts.heal_blocked_by
    first = facts.heal_blocked_by[0]
    summary = (
        f'{head} main-health fix parked behind task {first.task_id}, whose '
        f'merge request {first.request_id} waits in halted lane {first.lane}'
    )
    waiters = '\n'.join(
        f'  - task {w.task_id}: merge request {w.request_id}, lane {w.lane} (halted)'
        for w in facts.heal_blocked_by
    )
    detail = (
        f'Task {facts.task_id} is a main-health fix.  It owns a live park '
        f'{park.park_age_secs:.0f}s old (heal_blocked_by_merge_waiter_age_secs='
        f'{cfg.heal_blocked_by_merge_waiter_age_secs}) on modules held by '
        f'tasks whose merge requests wait in a halted merge lane:\n'
        f'{waiters}\n\n'
        f'This wait cannot end on its own.  A holder keeps its locks until its '
        f'merge lands, and its lane resumes only after this fix lands.  The '
        f'held lock is never preempted '
        f'(plans/scheduler-dispatch-scoring-and-lock-layer-prd.md §7), and an '
        f'auto-pin cannot help.  A human or the steward can cancel or requeue '
        f'the waiter\'s merge request so it releases its locks.\n\n'
        f'{tail}'
    )
    return summary, detail


def _park_blocked_text(
    facts: CandidateFacts, cfg: StarvationWatchdogConfig, head: str, tail: str,
) -> tuple[str, str]:
    park = facts.park_block
    assert park is not None
    summary = (
        f'{head} parked {_hours(park.park_age_secs)} behind live holder '
        f'task {park.blocking_holder}'
    )
    detail = (
        f'Task {facts.task_id} owns a live park, and its module '
        f'{park.blocking_module} is held by task {park.blocking_holder}.  The '
        f'park is {park.park_age_secs:.0f}s old (park_blocked_age_secs='
        f'{cfg.park_blocked_age_secs}).  An auto-pin cannot help: the task '
        f'waits on that holder finishing, so check whether task '
        f'{park.blocking_holder} is progressing or wedged.\n\n'
        f'{tail}'
    )
    return summary, detail


def _dual_text(
    facts: CandidateFacts, cfg: StarvationWatchdogConfig, head: str, tail: str,
    blockers: Sequence[Blocker],
) -> tuple[str, str]:
    age = facts.eligible_age_secs
    summary = (
        f'{head} eligible {_hours(age)}, {facts.skip_count} top-skips '
        f'(threshold {cfg.skip_threshold}); first blocker {_first_blocker(blockers)}'
    )
    detail = (
        f'Task {facts.task_id} has been dispatch-eligible for {age:.0f}s (idle_secs='
        f'{cfg.idle_secs}) and was skipped {facts.skip_count} times as the '
        f'top-scored candidate because it could not take its module locks.  '
        f'No reservation has resolved the contention.\n\n'
        f'{tail}'
    )
    return summary, detail


def _lock_refused_text(
    facts: CandidateFacts, cfg: StarvationWatchdogConfig, head: str, tail: str,
    blockers: Sequence[Blocker],
) -> tuple[str, str]:
    age = facts.eligible_age_secs
    summary = (
        f'{head} eligible {_hours(age)}, refused its locks in '
        f'{facts.lock_refusals} scans while lower-ranked tasks dispatched; '
        f'first blocker {_first_blocker(blockers)}'
    )
    detail = (
        f'Task {facts.task_id} has been dispatch-eligible for {age:.0f}s (idle_only_secs='
        f'{cfg.idle_only_secs}) and in {facts.lock_refusals} scans was refused '
        f'its module locks while a lower-ranked candidate dispatched, so its '
        f'priority does not explain the wait: its locks do.\n\n'
        f'{tail}'
    )
    return summary, detail


def escalation_text(
    facts: CandidateFacts,
    gate: StarvationGate,
    cfg: StarvationWatchdogConfig,
    blockers: Sequence[Blocker],
) -> tuple[str, str]:
    """The (summary, detail) of one task's watchdog escalation: one text builder per gate."""
    head = f'{STARVATION_WATCHDOG_MARKER} [{gate.value}]: task {facts.task_id}'
    tail = (
        f'eligible_age_secs={facts.eligible_age_secs:.0f}, skip_count={facts.skip_count}, '
        f'lock_refusals={facts.lock_refusals}, skip_threshold={cfg.skip_threshold}'
        f'\nBlockers:\n{_blocker_lines(blockers)}'
    )
    match gate:
        case StarvationGate.HEAL_BLOCKED_BY_MERGE_WAITER:
            summary, detail = _heal_blocked_text(facts, cfg, head, tail)
        case StarvationGate.PARK_BLOCKED:
            summary, detail = _park_blocked_text(facts, cfg, head, tail)
        case StarvationGate.DUAL:
            summary, detail = _dual_text(facts, cfg, head, tail, blockers)
        case StarvationGate.LOCK_REFUSED:
            summary, detail = _lock_refused_text(facts, cfg, head, tail, blockers)
        case _:
            assert_never(gate)
    return summary[:_SUMMARY_LIMIT], detail
