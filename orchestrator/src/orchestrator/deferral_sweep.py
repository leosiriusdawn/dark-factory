"""The deferral sweep: release each deferred task whose hold has lapsed, and say why a hold is stuck.

Contract: plans/deferral-flip-condition-prd.md decision 7.
"""

from __future__ import annotations

import logging
from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from enum import StrEnum
from pathlib import Path
from types import MappingProxyType
from typing import Any, Literal, Protocol

from escalation.queue import EscalationQueue
from shared.process_identity import Liveness, ProcessIdentity
from shared.task_claimant import has_live_claimant
from shared.task_deferral import (
    CarriedByDeferral,
    Deferral,
    DeferralRefusalCode,
    HeldBySessionDeferral,
    InvalidRecord,
    LapseCause,
    LegacyUnknownDeferral,
    PlanningDeferral,
    UntilConditionDeferral,
    lapse_cause,
    parse_record,
    record_to_json,
)
from shared.task_statuses import TaskStatus

from orchestrator.deferral_notices import SWEEP_AGENT_ID
from orchestrator.event_store import EventStore, EventType
from orchestrator.scheduler import DeferralRejection

logger = logging.getLogger(__name__)


class SurfaceReason(StrEnum):
    INVALID_RECORD = 'invalid_record'
    LIVENESS_UNKNOWN = 'liveness_unknown'
    OTHER_HOST = 'other_host'
    MERGE_IN_FLIGHT = 'merge_in_flight'
    MERGE_UNREADABLE = 'merge_unreadable'
    ECHO_MISSING = 'echo_missing'


@dataclass(frozen=True)
class Hold:
    surface: SurfaceReason | None = None


@dataclass(frozen=True)
class Notify:
    release_at: datetime


@dataclass(frozen=True)
class Flip:
    cause: LapseCause


Decision = Hold | Notify | Flip

_HOLDER_SURFACES = {
    None: Hold(surface=SurfaceReason.LIVENESS_UNKNOWN),
    Liveness.OTHER_HOST: Hold(surface=SurfaceReason.OTHER_HOST),
    Liveness.ALIVE: Hold(),
}


def _held_by_session(
    record: HeldBySessionDeferral,
    now: datetime,
    liveness: Liveness | None,
    dead_since: datetime | None,
    merge_in_flight: bool | None,
) -> Decision:
    if liveness is not Liveness.DEAD:
        return _HOLDER_SURFACES[liveness]
    first_dead = now if dead_since is None else dead_since
    if lapse_cause(record, now, first_dead) is None:
        return Notify(release_at=first_dead + timedelta(seconds=record.grace_secs))
    if merge_in_flight is None:
        return Hold(surface=SurfaceReason.MERGE_UNREADABLE)
    if merge_in_flight:
        return Hold(surface=SurfaceReason.MERGE_IN_FLIGHT)
    return Flip(LapseCause.HOLDER_LOST)


def decide(
    record: Deferral | InvalidRecord | None,
    now: datetime,
    liveness: Liveness | None,
    dead_since: datetime | None,
    merge_in_flight: bool | None,
) -> Decision:
    """What the sweep does with one deferred row this pass.

    liveness is the holder's, None when unreadable; dead_since is when this
    process first saw it dead; merge_in_flight None means the merge lane could
    not be read this pass. Each kind ignores the arguments not about it.
    """
    match record:
        case None | InvalidRecord():
            return Hold(surface=SurfaceReason.INVALID_RECORD)
        case UntilConditionDeferral():
            cause = lapse_cause(record, now, None)
            return Hold() if cause is None else Flip(cause)
        case HeldBySessionDeferral():
            return _held_by_session(record, now, liveness, dead_since, merge_in_flight)
        case CarriedByDeferral() | PlanningDeferral() | LegacyUnknownDeferral():
            return Hold()


class DeferralTaskStore(Protocol):
    """The task-store reads and writes the pass makes; Scheduler conforms."""

    @property
    def is_paused(self) -> bool: ...

    async def get_tasks(
        self, *, statuses: Iterable[str] | None, distinguish_failure: Literal[True],
    ) -> list[dict] | None: ...

    async def set_task_status(
        self,
        task_id: str,
        status: TaskStatus,
        *,
        agent_id: str | None,
        client_op_id: str | None,
        expected_stamped_at: str | None,
    ) -> dict | None: ...


@dataclass(frozen=True)
class SweepContext:
    """One pass's collaborators and settings; merge_held is the merge lane's custody of task ids."""

    tasks: DeferralTaskStore
    queue: EscalationQueue | None
    events: EventStore | None
    merge_held: Callable[[], frozenset[str]]
    project_id: str
    claimant_ttl: timedelta
    flip_failure_streak: int
    worktree_base: Path
    branch_prefix: str
    session_root: Path | None
    filing_claimant_run_id: str | None


@dataclass
class SweepMemory:
    """What the sweep remembers between passes, owned by its one registration.

    streaks maps a task id to (the stamped_at it failed on, consecutive failures).
    """

    dead_since: dict[ProcessIdentity, datetime] = field(default_factory=dict)
    notified: set[str] = field(default_factory=set)
    streaks: dict[str, tuple[str, int]] = field(default_factory=dict)
    last_surfaced: frozenset[str] = frozenset()


@dataclass(frozen=True)
class PassReport:
    evaluated: int = 0
    flipped: int = 0
    would_flip: int = 0
    notified: int = 0
    surfaced: Mapping[str, SurfaceReason] = field(default_factory=lambda: MappingProxyType({}))
    failed: int = 0


@dataclass(frozen=True)
class _Row:
    task_id: str
    task: Mapping[str, Any]
    record: Deferral | InvalidRecord | None

    @classmethod
    def of(cls, task: Mapping[str, Any]) -> _Row:
        metadata = task.get('metadata')
        raw = metadata.get('deferral') if isinstance(metadata, Mapping) else None
        return cls(str(task['id']), task, parse_record(raw))

    @property
    def stamped_at(self) -> str:
        """The record's stamped_at as stored, the flip's CAS value."""
        if self.record is None or isinstance(self.record, InvalidRecord):
            raise ValueError(f'task {self.task_id} carries no valid deferral record')
        return record_to_json(self.record)['stamped_at']


class _FlipOutcome(StrEnum):
    FLIPPED = 'flipped'
    RACED = 'raced'
    FAILED = 'failed'
    ECHO_MISSING = 'echo_missing'


@dataclass
class _Tally:
    evaluated: int = 0
    flipped: int = 0
    would_flip: int = 0
    notified: int = 0
    failed: int = 0
    surfaced: dict[str, SurfaceReason] = field(default_factory=dict)

    def report(self) -> PassReport:
        return PassReport(
            evaluated=self.evaluated,
            flipped=self.flipped,
            would_flip=self.would_flip,
            notified=self.notified,
            surfaced=MappingProxyType(dict(self.surfaced)),
            failed=self.failed,
        )


def _merge_custody(ctx: SweepContext) -> frozenset[str] | None:
    try:
        return ctx.merge_held()
    except Exception:
        logger.warning('deferral sweep: the merge lane could not be read this pass', exc_info=True)
        return None


@dataclass
class _SweepPass:
    memory: SweepMemory
    ctx: SweepContext
    now: datetime
    custody: frozenset[str] | None
    tally: _Tally = field(default_factory=_Tally)
    flipping: bool = True

    def merge_in_flight(self, row: _Row) -> bool | None:
        return None if self.custody is None else row.task_id in self.custody

    async def evaluate(self, row: _Row) -> None:
        self.tally.evaluated += 1
        if has_live_claimant(row.task, self.now, self.ctx.claimant_ttl):
            return
        decision = decide(row.record, self.now, None, None, self.merge_in_flight(row))
        match decision:
            case Hold(surface=SurfaceReason() as surface):
                self.tally.surfaced[row.task_id] = surface
            case Flip():
                await self.flip(row, decision)
            case Hold() | Notify():
                pass

    async def flip(self, row: _Row, decision: Flip) -> None:
        if not self.flipping:
            return
        outcome = await self._write_pending(row)
        match outcome:
            case _FlipOutcome.FLIPPED:
                self.tally.flipped += 1
                self._emit_expired(row, decision)
            case _FlipOutcome.FAILED:
                self.tally.failed += 1
            case _FlipOutcome.ECHO_MISSING:
                self.tally.surfaced[row.task_id] = SurfaceReason.ECHO_MISSING
                self.flipping = False
            case _FlipOutcome.RACED:
                pass

    async def _write_pending(self, row: _Row) -> _FlipOutcome:
        stamped_at = row.stamped_at
        try:
            response = await self.ctx.tasks.set_task_status(
                row.task_id,
                TaskStatus.PENDING,
                agent_id=SWEEP_AGENT_ID,
                client_op_id=f'deferral-flip:{self.ctx.project_id}:{row.task_id}:{stamped_at}',
                expected_stamped_at=stamped_at,
            )
        except DeferralRejection as exc:
            if exc.refusal is DeferralRefusalCode.CHANGED:
                logger.info('deferral sweep: task %s was re-stamped before its flip', row.task_id)
                return _FlipOutcome.RACED
            logger.warning('deferral sweep: flipping task %s was refused: %s', row.task_id, exc)
            return _FlipOutcome.FAILED
        except Exception:
            logger.warning('deferral sweep: flipping task %s failed', row.task_id, exc_info=True)
            return _FlipOutcome.FAILED
        if not isinstance(response, Mapping) or 'deferral_cleared' not in response:
            logger.warning(
                'deferral sweep: the write for task %s echoed no deferral_cleared, so the '
                'server predates the deferral gate; no more flips this pass', row.task_id,
            )
            return _FlipOutcome.ECHO_MISSING
        return _FlipOutcome.FLIPPED

    def _emit_expired(self, row: _Row, decision: Flip) -> None:
        if self.ctx.events is None or row.record is None or isinstance(row.record, InvalidRecord):
            return
        self.ctx.events.emit(
            EventType.deferral_expired,
            task_id=row.task_id,
            data={
                'task_id': row.task_id,
                'kind': row.record.kind.value,
                'cause': decision.cause.value,
                'record': record_to_json(row.record),
            },
        )


async def run_deferral_sweep_pass(
    memory: SweepMemory, ctx: SweepContext, *, now: datetime,
) -> PassReport:
    """One sweep over the project's deferred rows: release what has lapsed, surface what is stuck."""
    tasks = await ctx.tasks.get_tasks(
        statuses=[TaskStatus.DEFERRED.value], distinguish_failure=True,
    )
    if tasks is None:
        logger.warning('deferral sweep: the deferred rows could not be read this pass')
        return PassReport(failed=1)
    sweep = _SweepPass(memory, ctx, now, _merge_custody(ctx))
    for task in tasks:
        await sweep.evaluate(_Row.of(task))
    return sweep.tally.report()
