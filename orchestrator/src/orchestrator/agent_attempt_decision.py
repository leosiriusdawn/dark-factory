"""What to do about a task's remote attempt: the one decision behind admission, recovery and cleanup.

``decide`` reads one ``AttemptRecord`` and answers both questions the
workstation has about it. ``Decision.fenced`` says whether anything else may
touch the task: a launch, local or remote, a resume, and the teardown of its
lane all wait while it is. ``Decision.step`` says what the attempt needs next,
which its recovery owner carries out through ``AttemptRecord.after``.

Contract: ``plans/remote-agent-workers-prd.md`` §4.
"""

from __future__ import annotations

from collections.abc import Collection, Mapping
from dataclasses import dataclass
from datetime import datetime
from enum import StrEnum
from typing import Final

from orchestrator.agent_attempt_state import (
    BEFORE_START_INTENT,
    AttemptRecord,
    AttemptState,
    FenceReason,
    HoldReason,
    LeasePolicy,
    Owner,
    RemoteCopy,
)
from orchestrator.agent_execution import ProtocolIdentity


class RecoveryStep(StrEnum):
    NOTHING = 'nothing'
    WAIT = 'wait'
    """Its workflow is alive and in time."""
    RELEASE = 'release'
    FENCE = 'fence'
    PROBE = 'probe'
    """Ask the worker what became of it, and to stop it."""
    COLLECT = 'collect'
    SETTLE_EFFECTS = 'settle_effects'
    """Wait for the answers of the tool calls that may still get one."""
    PUBLISH = 'publish'
    """Plan the publication, or continue it by comparing each step's images."""
    HOLD = 'hold'
    ESCALATE = 'escalate'
    AWAIT_OPERATOR = 'await_operator'
    REAP = 'reap'
    """Delete the worker's copy, which nobody needs any more."""
    REPAIR_JOURNAL = 'repair_journal'
    """Nobody can say whether an attempt is active until an operator makes the journal readable."""


_UNFENCED: Final = frozenset({RecoveryStep.NOTHING, RecoveryStep.REAP})


@dataclass(frozen=True, kw_only=True)
class Decision:
    """What one attempt needs next, and why."""

    step: RecoveryStep
    detail: str
    attempt: AttemptRecord | None = None
    """The attempt it is about; None when the task has none, or when the journal cannot say."""
    due_at: datetime | None = None
    """When this decision has to be made again at the latest."""
    hold_reason: HoldReason | None = None
    """Why to hold it, exactly when ``step`` is ``HOLD``."""
    fence_reason: FenceReason | None = None
    """Why to fence it, exactly when ``step`` is ``FENCE``."""

    @property
    def fenced(self) -> bool:
        """Whether a launch, a resume or a teardown for the task has to wait."""
        return self.step not in _UNFENCED

    @classmethod
    def unreadable(cls, detail: str) -> Decision:
        """The decision while the journal cannot be read: an attempt may be active, so the task is fenced."""
        return cls(step=RecoveryStep.REPAIR_JOURNAL, detail=detail)


@dataclass(frozen=True)
class TaskFences:
    """Every task that is fenced at one moment, by its id within this project."""

    by_task: Mapping[str, Decision]
    journal_fault: str | None = None
    """Why the journal cannot say which tasks are fenced, so all of them are."""

    def on(self, task_id: str) -> Decision | None:
        """The decision that fences *task_id*, or None while nothing does."""
        if self.journal_fault is not None:
            return Decision.unreadable(self.journal_fault)
        return self.by_task.get(task_id)


def decide(
    record: AttemptRecord | None, *, now: datetime, live_claimants: Collection[str],
    protocols: Collection[ProtocolIdentity], policy: LeasePolicy, revoked_hosts: Collection[str] = (),
) -> Decision:
    """What to do about *record*, the latest attempt of its task, or None when it never had one.

    *live_claimants* are the task claims whose workflows run in this process,
    and *protocols* those this controller can still decode. *revoked_hosts* are
    the hosts a workflow's attempt may no longer run on.
    """
    if record is None:
        return Decision(step=RecoveryStep.NOTHING, detail='the task never had a remote attempt')
    if not record.is_active:
        return _about_an_ended(record)
    match record.owner:
        case Owner.WORKFLOW:
            return _about_a_workflows(record, now, live_claimants, revoked_hosts)
        case Owner.RECOVERY:
            return _about_recoverys(record, now, protocols, policy)
        case Owner.OPERATOR:
            hold = record.require_hold()
            return Decision(
                step=RecoveryStep.AWAIT_OPERATOR, attempt=record,
                detail=f'{hold.escalation_id}: {hold.cause.detail}; next: {hold.cause.next_action}',
            )


def _about_an_ended(record: AttemptRecord) -> Decision:
    match record.remote_copy:
        case RemoteCopy.RELEASABLE:
            return Decision(step=RecoveryStep.REAP, attempt=record, detail=f'{record.state}, and its copy is not needed')
        case RemoteCopy.UNSTORED:
            detail = f'{record.state}, but {record.host.name} may hold the only copy of its work'
        case RemoteCopy.REAPED:
            detail = f'{record.state}, and its copy is reaped'
    return Decision(step=RecoveryStep.NOTHING, attempt=record, detail=detail)


def _about_a_workflows(
    record: AttemptRecord, now: datetime, live_claimants: Collection[str], revoked_hosts: Collection[str],
) -> Decision:
    if record.identity.claimant not in live_claimants:
        reason, why = FenceReason.CONTROLLER_RESTARTED, f'its claimant {record.identity.claimant} is gone'
    elif record.is_overdue(now):
        reason, why = FenceReason.LEASE_EXPIRED, f'its workflow is overdue since {record.deadline}'
    elif record.host.name in revoked_hosts:
        reason, why = FenceReason.REVOKED, f'{record.host.name} is no longer trusted with it'
    else:
        return Decision(
            step=RecoveryStep.WAIT, attempt=record, detail='its workflow drives it', due_at=record.deadline)
    detail = f'{record.state}, and {why}'
    # The start intent is durable before the start is sent, so without one nothing was launched.
    if record.state in BEFORE_START_INTENT:
        return Decision(step=RecoveryStep.RELEASE, attempt=record, detail=detail, due_at=now)
    return Decision(step=RecoveryStep.FENCE, attempt=record, detail=detail, due_at=now, fence_reason=reason)


def _about_recoverys(
    record: AttemptRecord, now: datetime, protocols: Collection[ProtocolIdentity], policy: LeasePolicy,
) -> Decision:
    if record.never_launched:
        return Decision(
            step=RecoveryStep.RELEASE, attempt=record, detail='the worker proved that nothing was launched', due_at=now)
    if obstacle := _obstacle(record, now, protocols, policy):
        reason, detail = obstacle
        if record.state is not AttemptState.HELD:
            return Decision(
                step=RecoveryStep.HOLD, attempt=record, detail=detail, due_at=now, hold_reason=reason)
        cause = record.require_hold().cause
        return Decision(
            step=RecoveryStep.ESCALATE, attempt=record, due_at=now,
            detail=f'{detail}; held as {cause.reason}: {cause.detail}; next: {cause.next_action}',
        )
    step, _ = _next_work(record)
    return Decision(step=step, attempt=record, detail=f'{record.state}, owned by recovery', due_at=record.deadline)


def hold_reason_now(record: AttemptRecord) -> HoldReason:
    """What holds *record*'s attempt if its recovery stops now."""
    return _next_work(record)[1]


def _next_work(record: AttemptRecord) -> tuple[RecoveryStep, HoldReason]:
    """The first thing recovery is missing, whatever the state, and what holds the attempt if it stays missing."""
    if record.sealed is None:
        return RecoveryStep.PROBE, _why_unsealed(record)
    if record.stored is None:
        return RecoveryStep.COLLECT, HoldReason.RESULT_UNAVAILABLE
    if record.open_effects:
        return RecoveryStep.SETTLE_EFFECTS, HoldReason.EFFECT_UNKNOWN
    return RecoveryStep.PUBLISH, HoldReason.PUBLICATION_STALLED


def _why_unsealed(record: AttemptRecord) -> HoldReason:
    if record.termination_observed:
        return HoldReason.RESULT_UNAVAILABLE
    return HoldReason.WORKER_UNREACHABLE if record.last_answer is None else HoldReason.TERMINATION_UNPROVEN


def _obstacle(
    record: AttemptRecord, now: datetime, protocols: Collection[ProtocolIdentity], policy: LeasePolicy,
) -> tuple[HoldReason, str] | None:
    """Why recovery cannot go on by itself, or None while it can."""
    held = record.require_hold() if record.state is AttemptState.HELD else None
    if held is not None and held.retry is None and held.cause.reason is HoldReason.PUBLICATION_CONFLICT:
        return held.cause.reason, 'trying again cannot help'
    pinned = record.pins.protocol
    if record.stored is None and pinned not in protocols:
        known = [f'{protocol.version}/{protocol.fingerprint[:12]}' for protocol in protocols]
        return HoldReason.PROTOCOL_UNSUPPORTED, (
            f'it speaks protocol {pinned.version}/{pinned.fingerprint[:12]}, this controller only {known}')
    if record.state is AttemptState.RECONCILING and record.unanswered_probes >= policy.max_unanswered_probes:
        return HoldReason.WORKER_UNREACHABLE, f'{record.unanswered_probes} probes in a row were not answered'
    retried = held is not None and held.retry is not None
    if record.stored is not None and not retried and (lost := record.lost_effects(now, policy)):
        calls = '; '.join(effect.named for effect in lost)
        return HoldReason.EFFECT_UNKNOWN, f'nothing will tell any more what these tool calls did: {calls}'
    if record.is_overdue(now):
        _, reason = _next_work(record)
        return reason, f'{record.state} is overdue since {record.deadline}'
    return None
