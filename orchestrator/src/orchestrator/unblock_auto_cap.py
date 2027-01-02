"""The per-task runaway cap on unblock_auto investigations: may another one start?

Every block of a task with a worktree may start an investigation, so a task
that blocks in a loop buys one per turn. Between 2026-09-23 and 2026-10-17
eleven tasks of the solar projects did: 7,380 investigations and USD 948, one
per task about every 100 s. No ordinary task comes near the caps
(``orchestrator/src/orchestrator/config.py::UnblockAutoConfig``): over 1,426 of
them the most was 7 investigations in a day and USD 5.15 in a lifetime.

What stops the loop is a latch in the task's metadata, not the trip's
escalation being open: the L1 watcher closes a stranded-blocked L1 within
minutes as stale, and the loop would resume. So only a human or an L2
resolution releases the latch, and a release starts both counts afresh: a
lifetime sum never falls, so without that the next block would trip again.

The cap stops agent spend, not dispatch churn: the task may keep re-blocking
(task 4082). Each refusal is one ``phase_skipped`` row, which keeps that loop
countable in runs.db. An investigation already running is never touched.
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Mapping
from dataclasses import asdict, dataclass, fields, replace
from datetime import datetime, timedelta
from typing import TYPE_CHECKING, Any, Final, Protocol

from escalation.categories import EscalationCategory
from escalation.classify import ATTENDED_SEAT, HUMAN_RULED, SeatTier, resolver_tier
from escalation.filing import (
    EscalationDraft,
    EscalationFiler,
    Filed,
    FilingPolicy,
    ReservedId,
    TaskSubject,
)
from escalation.models import EscalationStatus
from shared.roles import RoleName
from shared.task_metadata_wire import MetadataMode
from shared.transcript_fields import aware_timestamp

from orchestrator.event_store import EventType
from orchestrator.triage_text import clip_cause, clip_summary
from orchestrator.workflow_types import WorkflowState

if TYPE_CHECKING:
    from escalation.models import Escalation
    from escalation.queue import EscalationQueue
    from shared.cost_store import CostStore, TaskRoleUsage

    from orchestrator.config import UnblockAutoConfig
    from orchestrator.event_store import EventStore

__all__ = ['CAP_LATCH_KEY', 'refuse_over_cap']

logger = logging.getLogger(__name__)

CAP_LATCH_KEY: Final = 'x_unblock_auto_cap'
CAP_EXCEEDED_STATUS: Final = 'cap_exceeded'
REFUSAL_REASON: Final = 'dry_run_cap_exceeded'
WINDOW: Final = timedelta(hours=24)

_WINDOW_HOURS: Final = WINDOW // timedelta(hours=1)
_ROLE: Final = RoleName.UNBLOCK_AUTO.value
_FILER_ROLE: Final = 'orchestrator-unblock-auto-cap'
_HUMAN_REVIEW_REQUIRED: Final = 'human-review-required'
_RELEASING_TIERS: Final = frozenset({HUMAN_RULED, ATTENDED_SEAT, SeatTier.CASCADE.value})
_RUNBOOK: Final = 'OPERATIONS.md § "The unblock_auto per-task cap"'


class TaskMetadataStore(Protocol):
    async def update_task(
        self, task_id: str, metadata: dict, *, metadata_mode: MetadataMode,
    ) -> None: ...


@dataclass(frozen=True)
class CapLatch:
    """What ``metadata[CAP_LATCH_KEY]`` records of a task's latest trip, and of its clearance."""

    latched: bool
    tripped_at: str | None = None
    cleared_at: str | None = None
    cleared_by: str | None = None
    investigations_in_window: int | None = None
    cost_usd: float | None = None
    last_block_reason: str | None = None
    escalation_id: str | None = None

    @classmethod
    def from_metadata(cls, raw: object) -> CapLatch | None:
        """The latch *raw* holds, or None when it holds no record.

        A human may have written it by hand, so a missing field reads as None
        and anything but a literal true as not latched.
        """
        if not isinstance(raw, Mapping):
            return None
        known = {field.name: raw.get(field.name) for field in fields(cls)}
        return cls(**{**known, 'latched': raw.get('latched') is True})

    def to_metadata(self) -> dict[str, Any]:
        return asdict(self)

    def baseline(self, now: datetime) -> datetime | None:
        """When usage started counting afresh, or None when *cleared_at* names no past instant.

        A mistyped future clearance would otherwise switch the cap off until then.
        """
        cleared_at = aware_timestamp(self.cleared_at)
        return cleared_at if cleared_at is not None and cleared_at <= now else None


def _releases(trip: Escalation) -> bool:
    """Whether the close of *trip* is a human's or an L2's ruling to investigate again.

    A dismissal is neither: it asks for no change.
    """
    return trip.status == EscalationStatus.RESOLVED and (
        trip.level >= 2 or resolver_tier(trip) in _RELEASING_TIERS
    )


async def refuse_over_cap(
    *,
    task_id: str,
    project_id: str,
    worktree: str,
    metadata: Mapping[str, Any] | None,
    block_reason: str,
    cfg: UnblockAutoConfig,
    cost_store: CostStore | None,
    scheduler: TaskMetadataStore,
    event_store: EventStore | None,
    escalation_queue: EscalationQueue | None,
    now: datetime,
) -> bool:
    """Whether the investigation this block of *task_id* would start is refused.

    *metadata* is the task's current blob, or None when the task could not be
    read. The first refusal trips the cap: it latches the task, appends a
    ``cap_exceeded`` proposal entry and files one blocking L1. Later ones only
    count themselves. Never raises: a ledger that cannot be read lets the
    investigation run, and every other failure is logged without changing the
    answer.
    """
    gate = _CapGate(
        task_id=task_id,
        project_id=project_id,
        worktree=worktree,
        block_reason=clip_cause(block_reason),
        cfg=cfg,
        cost_store=cost_store,
        scheduler=scheduler,
        event_store=event_store,
        escalation_queue=escalation_queue,
        now=now,
    )
    return await gate.refuses(metadata)


@dataclass(frozen=True, kw_only=True)
class _CapGate:
    """One block of one task put to the cap."""

    task_id: str
    project_id: str
    worktree: str
    block_reason: str
    cfg: UnblockAutoConfig
    cost_store: CostStore | None
    scheduler: TaskMetadataStore
    event_store: EventStore | None
    escalation_queue: EscalationQueue | None
    now: datetime

    async def refuses(self, metadata: Mapping[str, Any] | None) -> bool:
        latch = CapLatch.from_metadata((metadata or {}).get(CAP_LATCH_KEY))
        if latch is not None and latch.latched:
            released = await self._release(latch)
            if released is None:
                self._count_refusal(tripped=False, usage=None, escalation_id=latch.escalation_id)
                return True
            latch = released
        usage = await self._usage(latch.baseline(self.now) if latch else None)
        if usage is None or not self._at_a_cap(usage):
            return False
        if metadata is None:
            # The unread latch may already hold this trip, or its clearance.
            self._count_refusal(tripped=False, usage=usage, escalation_id=None)
        else:
            await self._trip(usage)
        return True

    async def _release(self, latch: CapLatch) -> CapLatch | None:
        """*latch* cleared by the close of its trip's escalation, or None while it holds.

        A close stamped after this block began releases the next block: it is
        no baseline for this one.
        """
        trip = await self._trip_record(latch)
        if trip is None or not _releases(trip):
            return None
        released = replace(
            latch,
            latched=False,
            cleared_at=trip.resolved_at or self.now.isoformat(),
            cleared_by=(
                f'l2:{trip.cascade_parent_id}' if trip.cascade_parent_id
                else f'escalation:{trip.id}'
            ),
        )
        if released.baseline(self.now) is None:
            return None
        written = await self._write({CAP_LATCH_KEY: released.to_metadata()}, 'merge')
        return released if written else None

    async def _trip_record(self, latch: CapLatch) -> Escalation | None:
        if self.escalation_queue is None or latch.escalation_id is None:
            return None
        try:
            return await asyncio.to_thread(self.escalation_queue.get, latch.escalation_id)
        except Exception:
            logger.warning(
                'unblock_auto cap: reading the trip record %s of task %s failed; the cap holds',
                latch.escalation_id, self.task_id, exc_info=True,
            )
            return None

    def _at_a_cap(self, usage: TaskRoleUsage) -> bool:
        return (
            usage.invocations >= self.cfg.per_task_max_investigations_24h
            or usage.cost_usd >= self.cfg.per_task_budget_usd
        )

    async def _usage(self, baseline: datetime | None) -> TaskRoleUsage | None:
        """The ledger's figures since *baseline*, or None when it has no answer, which never refuses.

        Failing closed would turn one runs.db hiccup into a fleet with no
        investigations, and a loop already caught is held by its latch.
        """
        if self.cost_store is None:
            logger.debug('unblock_auto cap: no cost store, task %s is not checked', self.task_id)
            return None
        window_start = self.now - WINDOW
        try:
            return await self.cost_store.task_role_usage(
                self.project_id, self.task_id, _ROLE,
                count_since=max(window_start, baseline) if baseline else window_start,
                cost_since=baseline,
            )
        except Exception:
            logger.warning(
                'unblock_auto cap: reading the usage of task %s failed; its investigation '
                'runs unchecked', self.task_id, exc_info=True,
            )
            return None

    async def _trip(self, usage: TaskRoleUsage) -> None:
        """Latch the task, then report the trip once.

        The latch is what keeps a trip to one report, so nothing is reported
        until it is persisted. Resolving the record it names is what releases
        it, so where there is a queue, no latch is set without a reserved id.
        Either failure leaves the next block to trip instead.
        """
        reserved = await self._reserve_id()
        nameable = reserved is not None or self.escalation_queue is None
        if not (nameable and await self._latch(usage, reserved)):
            self._count_refusal(tripped=False, usage=usage, escalation_id=None)
            return
        await self._write({'dry_run_proposals': [self._entry(usage)]}, 'additive')
        await self._file(usage, reserved)
        self._count_refusal(
            tripped=True, usage=usage, escalation_id=reserved.id if reserved else None,
        )

    async def _latch(self, usage: TaskRoleUsage, reserved: ReservedId | None) -> bool:
        """Whether the task store now holds the latch of this trip."""
        latch = CapLatch(
            latched=True,
            tripped_at=self.now.isoformat(),
            investigations_in_window=usage.invocations,
            cost_usd=usage.cost_usd,
            last_block_reason=self.block_reason,
            escalation_id=reserved.id if reserved else None,
        )
        return await self._write({CAP_LATCH_KEY: latch.to_metadata()}, 'merge')

    async def _reserve_id(self) -> ReservedId | None:
        if self.escalation_queue is None:
            return None
        try:
            return await EscalationFiler(self.escalation_queue).reserve_id(TaskSubject(self.task_id))
        except Exception:
            logger.warning(
                'unblock_auto cap: reserving the escalation id of the trip on task %s failed',
                self.task_id, exc_info=True,
            )
            return None

    async def _write(self, metadata: dict[str, Any], mode: MetadataMode) -> bool:
        """Whether the task store took *metadata*."""
        try:
            await self.scheduler.update_task(self.task_id, metadata, metadata_mode=mode)
        except Exception:
            logger.warning(
                'unblock_auto cap: writing %s on task %s failed',
                sorted(metadata), self.task_id, exc_info=True,
            )
            return False
        return True

    def _figures(self, usage: TaskRoleUsage) -> str:
        return (
            f'{usage.invocations} investigations in {_WINDOW_HOURS} h '
            f'(cap {self.cfg.per_task_max_investigations_24h}) and '
            f'USD {usage.cost_usd:.2f} (cap {self.cfg.per_task_budget_usd:.2f})'
        )

    def _entry(self, usage: TaskRoleUsage) -> dict[str, Any]:
        return {
            'status': CAP_EXCEEDED_STATUS,
            'proposal_text': (
                f'No investigation ran: the task reached its unblock_auto cap with '
                f'{self._figures(usage)}. None runs until the cap is cleared: {_RUNBOOK}.'
            ),
            'risk_label': _HUMAN_REVIEW_REQUIRED,
            'files_referenced': [],
            'block_reason': self.block_reason,
            'timestamp': self.now.isoformat(),
        }

    async def _file(self, usage: TaskRoleUsage, reserved: ReservedId | None) -> None:
        if self.escalation_queue is None:
            logger.warning(
                'unblock_auto cap: no escalation queue, so the trip on task %s is not filed',
                self.task_id,
            )
            return
        try:
            outcome = await EscalationFiler(self.escalation_queue).file(
                self._draft(usage, reserved), FilingPolicy.none(),
            )
        except Exception:
            logger.warning(
                'unblock_auto cap: filing the trip on task %s failed', self.task_id, exc_info=True,
            )
            return
        if not isinstance(outcome, Filed):
            logger.warning(
                'unblock_auto cap: the trip on task %s was not filed as an open record: %r',
                self.task_id, outcome,
            )

    def _draft(self, usage: TaskRoleUsage, reserved: ReservedId | None) -> EscalationDraft:
        figures = self._figures(usage)
        return EscalationDraft(
            subject=TaskSubject(self.task_id),
            reserved_id=reserved,
            agent_role=_FILER_ROLE,
            category=EscalationCategory.UNBLOCK_AUTO_CAP_EXCEEDED,
            severity='blocking',
            suggested_action='manual_intervention',
            worktree=self.worktree,
            project_id=self.project_id or None,
            summary=clip_summary(
                f'Task {self.task_id} keeps blocking: unblock_auto stopped after {figures}. '
                f'Last block: {self.block_reason}'
            ),
            detail='\n'.join((
                f'unblock_auto ran {figures} on this task. The spend counts from the last time '
                'the cap was cleared, or from the task\'s first investigation.',
                f'Last block reason: {self.block_reason}',
                'No further investigation starts while the cap is latched. Find out why the task '
                'keeps blocking first, then let it investigate again in one of two ways:',
                '- resolve this record, from a human seat or at L2. Dismissing it keeps the latch;',
                f'- write metadata.{CAP_LATCH_KEY} with metadata_mode=\'merge\': '
                '{"latched": false, "cleared_at": "<now, ISO-8601 UTC>", "cleared_by": "human:<who>"}.',
                f'Runbook: {_RUNBOOK}.',
            )),
        )

    def _count_refusal(
        self, *, tripped: bool, usage: TaskRoleUsage | None, escalation_id: str | None,
    ) -> None:
        """Count this refusal; *usage* is None when the latch alone answered, with no ledger read."""
        logger.info(
            'unblock_auto cap: no investigation for task %s (block reason %r): %s; trip record: %s',
            self.task_id, self.block_reason,
            'already latched' if usage is None else self._figures(usage),
            escalation_id,
        )
        if self.event_store is None:
            return
        measured = {} if usage is None else {
            'investigations_in_window': usage.invocations,
            'cost_usd': usage.cost_usd,
        }
        self.event_store.emit(
            EventType.phase_skipped,
            task_id=self.task_id,
            phase=WorkflowState.BLOCKED.value,
            role=_ROLE,
            data={
                'reason': REFUSAL_REASON,
                'tripped': tripped,
                **measured,
                'window_hours': _WINDOW_HOURS,
                'max_investigations': self.cfg.per_task_max_investigations_24h,
                'budget_usd': self.cfg.per_task_budget_usd,
                'block_reason': self.block_reason,
                'escalation_id': escalation_id,
            },
        )
