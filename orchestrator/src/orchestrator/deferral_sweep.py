"""The deferral sweep: release each deferred task whose hold has lapsed, and say why a hold is stuck.

Contract: plans/deferral-flip-condition-prd.md decision 7.
"""

from __future__ import annotations

import asyncio
import dataclasses
import logging
from collections.abc import Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from enum import StrEnum
from pathlib import Path
from types import MappingProxyType
from typing import Any, Literal, Protocol

from escalation.queue import EscalationQueue
from shared import process_identity
from shared.process_identity import Liveness, ProcessIdentity, ProcessIdentityUnreadable
from shared.session.records import resolve_session_slug_for_pid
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
    UntilEscalationDeferral,
    lapse_cause,
    parse_record,
    record_to_json,
)
from shared.task_statuses import TaskStatus

from orchestrator.deferral_notices import (
    SWEEP_AGENT_ID,
    HeldTask,
    HolderNotice,
    ensure_flip_stuck_alarm,
    file_holder_notice,
    holder_sentinel,
    notice_exists,
)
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


def _release_at(record: HeldBySessionDeferral, first_dead: datetime) -> datetime:
    return first_dead + timedelta(seconds=record.grace_secs)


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
        return Notify(release_at=_release_at(record, first_dead))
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
        case (
            CarriedByDeferral()
            | PlanningDeferral()
            | LegacyUnknownDeferral()
            | UntilEscalationDeferral()
        ):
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


@dataclass(frozen=True)
class FlipStreak:
    """One task's consecutive failed releases of the record stamped *stamped_at*.

    alarmed is True once the task's stuck-flip alarm is on file; only then does
    the sweep stop retrying it.
    """

    stamped_at: str
    failures: int
    alarmed: bool = False


@dataclass
class SweepMemory:
    """What the sweep remembers between passes, owned by its one registration."""

    dead_since: dict[ProcessIdentity, datetime] = field(default_factory=dict)
    notified: set[str] = field(default_factory=set)
    streaks: dict[str, FlipStreak] = field(default_factory=dict)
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
    def holder(self) -> ProcessIdentity | None:
        return self.record.holder if isinstance(self.record, HeldBySessionDeferral) else None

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


@dataclass(frozen=True)
class _FlipResult:
    outcome: _FlipOutcome
    error: str = ''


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


HolderLiveness = Mapping[ProcessIdentity, Liveness | None]


def _read_liveness(holder: ProcessIdentity) -> Liveness | None:
    try:
        return process_identity.liveness(holder)
    except ProcessIdentityUnreadable:
        logger.warning(
            'deferral sweep: the liveness of holder pid %s is unreadable', holder.pid,
            exc_info=True,
        )
        return None


async def _holder_liveness(rows: Sequence[_Row]) -> dict[ProcessIdentity, Liveness | None]:
    holders = dict.fromkeys(row.holder for row in rows if row.holder is not None)
    return {holder: await asyncio.to_thread(_read_liveness, holder) for holder in holders}


def _remember_deaths(memory: SweepMemory, liveness: HolderLiveness, now: datetime) -> None:
    """First-seen-dead times for this pass's holders; a holder holding nothing is forgotten."""
    for holder in memory.dead_since.keys() - liveness.keys():
        del memory.dead_since[holder]
    memory.notified &= {holder_sentinel(holder) for holder in liveness}
    for holder, state in liveness.items():
        if state is Liveness.DEAD:
            memory.dead_since.setdefault(holder, now)


def _held_task(
    ctx: SweepContext, task_id: str, record: HeldBySessionDeferral, first_dead: datetime,
) -> HeldTask:
    release_at = _release_at(record, first_dead)
    worktree = ctx.worktree_base / task_id
    if not worktree.is_dir():
        return HeldTask(task_id, None, None, release_at)
    return HeldTask(task_id, worktree, f'{ctx.branch_prefix}{task_id}', release_at)


def _ensure_notice(queue: EscalationQueue, ctx: SweepContext, notice: HolderNotice) -> bool:
    """File the notice unless its holder has one; True when this call filed it. Blocking."""
    if notice_exists(queue, holder_sentinel(notice.identity)):
        return False
    slug = resolve_session_slug_for_pid(notice.identity.pid, root=ctx.session_root)
    file_holder_notice(
        queue, dataclasses.replace(notice, slug=slug),
        filing_claimant_run_id=ctx.filing_claimant_run_id,
    )
    return True


def _needs_notice(decision: Decision | None) -> bool:
    return isinstance(decision, Notify) or decision == Flip(LapseCause.HOLDER_LOST)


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
    liveness: HolderLiveness
    paused: bool
    tally: _Tally = field(default_factory=_Tally)
    flipping: bool = True
    unnoticed: set[ProcessIdentity] = field(default_factory=set)

    def merge_in_flight(self, row: _Row) -> bool | None:
        return None if self.custody is None else row.task_id in self.custody

    def plan(self, row: _Row) -> Decision | None:
        """The row's decision, or None when a live claimant holds it."""
        if has_live_claimant(row.task, self.now, self.ctx.claimant_ttl):
            return None
        holder = row.holder
        return decide(
            row.record,
            self.now,
            None if holder is None else self.liveness[holder],
            None if holder is None else self.memory.dead_since.get(holder),
            self.merge_in_flight(row),
        )

    async def notify_holders(self, planned: Sequence[tuple[_Row, Decision | None]]) -> None:
        """File each dead holder's notice before any of its rows flips."""
        by_holder: dict[ProcessIdentity, list[tuple[str, HeldBySessionDeferral]]] = {}
        needed: set[ProcessIdentity] = set()
        for row, decision in planned:
            record = row.record
            if not isinstance(record, HeldBySessionDeferral):
                continue
            if self.liveness[record.holder] is not Liveness.DEAD:
                continue
            by_holder.setdefault(record.holder, []).append((row.task_id, record))
            if _needs_notice(decision):
                needed.add(record.holder)
        for holder, held in by_holder.items():
            if holder in needed and holder_sentinel(holder) not in self.memory.notified:
                await self._notice(holder, held)

    async def _notice(
        self, holder: ProcessIdentity, held: Sequence[tuple[str, HeldBySessionDeferral]],
    ) -> None:
        queue = self.ctx.queue
        if queue is None:
            logger.warning('deferral sweep: no escalation queue for holder pid %s', holder.pid)
            self.unnoticed.add(holder)
            return
        first_dead = self.memory.dead_since[holder]
        notice = HolderNotice(
            identity=holder,
            slug=None,
            held=tuple(_held_task(self.ctx, task_id, record, first_dead) for task_id, record in held),
            noticed_at=self.now,
            paused=self.paused,
        )
        try:
            filed = await asyncio.to_thread(_ensure_notice, queue, self.ctx, notice)
        except Exception:
            logger.warning(
                'deferral sweep: filing the notice of holder pid %s failed', holder.pid,
                exc_info=True,
            )
            self.unnoticed.add(holder)
            return
        self.memory.notified.add(holder_sentinel(holder))
        self.tally.notified += int(filed)

    async def act(self, row: _Row, decision: Decision | None) -> None:
        match decision:
            case Hold(surface=SurfaceReason() as surface):
                self.tally.surfaced[row.task_id] = surface
            case Flip(cause=LapseCause.HOLDER_LOST) if row.holder in self.unnoticed:
                self.tally.failed += 1
            case Flip():
                await self.flip(row, decision)
            case Hold() | Notify() | None:
                pass

    async def flip(self, row: _Row, decision: Flip) -> None:
        if not self.flipping or self._stuck(row):
            return
        if self.paused:
            self.tally.would_flip += 1
            return
        result = await self._write_pending(row)
        match result.outcome:
            case _FlipOutcome.FLIPPED:
                self.memory.streaks.pop(row.task_id, None)
                self.tally.flipped += 1
                self._emit_expired(row, decision)
            case _FlipOutcome.FAILED:
                await self._count_failure(row, result.error)
            case _FlipOutcome.ECHO_MISSING:
                self.tally.surfaced[row.task_id] = SurfaceReason.ECHO_MISSING
                self.flipping = False
            case _FlipOutcome.RACED:
                self.memory.streaks.pop(row.task_id, None)

    def _stuck(self, row: _Row) -> bool:
        """Whether the row's stuck-flip alarm is on file for the record it still carries."""
        streak = self.memory.streaks.get(row.task_id)
        if streak is None:
            return False
        if streak.stamped_at != row.stamped_at:
            del self.memory.streaks[row.task_id]
            return False
        return streak.alarmed

    async def _count_failure(self, row: _Row, error: str) -> None:
        """Count a failed release; from the streak's threshold on, retry the alarm until it is on file."""
        self.tally.failed += 1
        streak = self.memory.streaks.get(row.task_id)
        failures = 1 if streak is None else streak.failures + 1
        alarmed = failures >= self.ctx.flip_failure_streak and await asyncio.to_thread(
            ensure_flip_stuck_alarm,
            self.ctx.queue,
            task_id=row.task_id,
            failures=failures,
            last_error=error,
            event_store=self.ctx.events,
            filing_claimant_run_id=self.ctx.filing_claimant_run_id,
        )
        self.memory.streaks[row.task_id] = FlipStreak(row.stamped_at, failures, alarmed)

    async def _write_pending(self, row: _Row) -> _FlipResult:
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
                return _FlipResult(_FlipOutcome.RACED)
            logger.warning('deferral sweep: flipping task %s was refused: %s', row.task_id, exc)
            return _FlipResult(_FlipOutcome.FAILED, str(exc))
        except Exception as exc:
            logger.warning('deferral sweep: flipping task %s failed', row.task_id, exc_info=True)
            return _FlipResult(_FlipOutcome.FAILED, repr(exc))
        if not isinstance(response, Mapping) or 'deferral_cleared' not in response:
            logger.warning(
                'deferral sweep: the write for task %s echoed no deferral_cleared, so the '
                'server predates the deferral gate; no more flips this pass', row.task_id,
            )
            return _FlipResult(_FlipOutcome.ECHO_MISSING)
        return _FlipResult(_FlipOutcome.FLIPPED)

    def _emit_expired(self, row: _Row, decision: Flip) -> None:
        if row.record is None or isinstance(row.record, InvalidRecord):
            return
        _emit(self.ctx.events, EventType.deferral_expired, task_id=row.task_id, data={
            'task_id': row.task_id,
            'kind': row.record.kind.value,
            'cause': decision.cause.value,
            'record': record_to_json(row.record),
        })


def _emit(
    events: EventStore | None, event_type: EventType, *, task_id: str | None, data: dict[str, Any],
) -> None:
    if events is None:
        return
    try:
        events.emit(event_type, task_id=task_id, data=data)
    except Exception:
        logger.warning('deferral sweep: emitting %s failed', event_type, exc_info=True)


def _emit_pass_event(ctx: SweepContext, report: PassReport) -> None:
    _emit(ctx.events, EventType.deferral_sweep_pass, task_id=None, data={
        'evaluated': report.evaluated,
        'flipped': report.flipped,
        'would_flip': report.would_flip,
        'notified': report.notified,
        'surfaced': len(report.surfaced),
        'failed': report.failed,
    })


def _remember_surfaced(memory: SweepMemory, report: PassReport) -> bool:
    """Replace the remembered surfaced ids with this pass's, warning of new ones; True when they changed."""
    surfaced = frozenset(report.surfaced)
    newly: dict[SurfaceReason, list[str]] = {}
    for task_id, reason in report.surfaced.items():
        if task_id not in memory.last_surfaced:
            newly.setdefault(reason, []).append(task_id)
    if newly:
        logger.warning('deferral sweep: newly surfaced holds: %s', '; '.join(
            f'{reason.value}: {", ".join(task_ids)}' for reason, task_ids in newly.items()
        ))
    changed = surfaced != memory.last_surfaced
    memory.last_surfaced = surfaced
    return changed


def _forget_absent_streaks(memory: SweepMemory, rows: Sequence[_Row]) -> None:
    present = {row.task_id for row in rows}
    for task_id in memory.streaks.keys() - present:
        del memory.streaks[task_id]


async def run_deferral_sweep_pass(
    memory: SweepMemory, ctx: SweepContext, *, now: datetime,
) -> PassReport:
    """One sweep over the project's deferred rows: release what has lapsed, surface what is stuck."""
    tasks = await ctx.tasks.get_tasks(
        statuses=[TaskStatus.DEFERRED.value], distinguish_failure=True,
    )
    if tasks is None:
        logger.warning('deferral sweep: the deferred rows could not be read this pass')
        report = PassReport(failed=1)
        _emit_pass_event(ctx, report)
        return report
    rows = [_Row.of(task) for task in tasks]
    liveness = await _holder_liveness(rows)
    _remember_deaths(memory, liveness, now)
    _forget_absent_streaks(memory, rows)
    sweep = _SweepPass(
        memory, ctx, now, _merge_custody(ctx), liveness, paused=ctx.tasks.is_paused,
        tally=_Tally(evaluated=len(rows)),
    )
    planned = [(row, sweep.plan(row)) for row in rows]
    await sweep.notify_holders(planned)
    for row, decision in planned:
        await sweep.act(row, decision)
    report = sweep.tally.report()
    surfaced_changed = _remember_surfaced(memory, report)
    active = report.flipped or report.would_flip or report.notified or report.failed
    if surfaced_changed or active:
        _emit_pass_event(ctx, report)
    return report
