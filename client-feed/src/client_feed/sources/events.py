"""Facts read from the orchestrator's runs.db: a batched cursor over events.id, and stateless whole-store readers.

Rows come from the shared runs.db read model (shared/src/shared/runs_read/), run on one snapshot per reader.
Each payload model sees only its own field names, read from the decoded row's data, so no other key reaches it.
A row the read model cannot decode refuses the read: its MalformedEventRow becomes an unreadable StoreReadError
naming the row, so the events source degrades for the pass while the other sources still publish.
"""

from __future__ import annotations

import math
import sqlite3
from collections.abc import Callable, Iterable, Iterator, Mapping
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import UTC, datetime
from enum import StrEnum
from pathlib import Path
from types import MappingProxyType
from typing import Any, Final, Self, TypeVar

from pydantic import (
    BaseModel,
    ConfigDict,
    StrictBool,
    ValidationError,
    model_validator,
)
from shared.project_layout import runs_db
from shared.run_events import EventType
from shared.runs_read.events import EventRow, MalformedEventRow, events_of_any_type, events_of_types
from shared.runs_read.query import run_query
from shared.runs_read.task_results import review_cycle_totals
from shared.tasks_db_readonly import SqliteStore

from client_feed.contract import (
    NOT_RECORDED,
    CommitSha,
    NonNegativeInt,
    NotRecorded,
    ReviewCounts,
    SchedulerState,
    Source,
    VerifyKind,
)
from client_feed.sources.store import StoreProblem, StoreReadError, read_only
from client_feed.sources.task_id import task_id_of


class SkipReason(StrEnum):
    MALFORMED_PAYLOAD = 'malformed_payload'
    BAD_TIMESTAMP = 'bad_timestamp'


@dataclass(frozen=True)
class LandedCommit:
    event_id: int
    at: datetime
    commit: str
    task_ids: tuple[int, ...]


@dataclass(frozen=True)
class VerifyVerdict:
    event_id: int
    at: datetime
    kind: VerifyKind
    passed: bool
    duration_ms: int | None
    commit: str | None
    task_id: int | None


@dataclass(frozen=True)
class PhaseChange:
    event_id: int
    at: datetime
    task_id: int
    phase: str
    entered: bool


StreamEvent = LandedCommit | VerifyVerdict | PhaseChange


@dataclass(frozen=True)
class SkippedRow:
    """A row of a mapped type that could not be projected; reported so it neither vanishes nor stalls the cursor."""

    event_id: int
    event_type: EventType
    reason: SkipReason


@dataclass(frozen=True)
class EventBatch:
    """The mapped rows after a cursor; `cursor` is the last row read, `has_more` whether the limit was reached."""

    events: tuple[StreamEvent, ...]
    skipped: tuple[SkippedRow, ...]
    cursor: int
    has_more: bool


class _Payload(BaseModel):
    """The allowlist of one event type's `data` keys; an absent key arrives as null."""

    model_config = ConfigDict(frozen=True, extra='forbid')


_LANDED_STATE: Final = 'done'


class _MergeFinalized(_Payload):
    state: str | None
    merge_sha: CommitSha | None

    @model_validator(mode='after')
    def _a_landing_names_its_commit(self) -> Self:
        if self.state == _LANDED_STATE and self.merge_sha is None:
            raise ValueError('a done merge_finalized carries no merge_sha')
        return self


class _TrainMerged(_Payload):
    member_task_ids: tuple[str, ...]
    merge_commit_sha: CommitSha


class _MergeVerify(_Payload):
    passed: StrictBool
    duration_ms: NonNegativeInt | None
    merge_sha: CommitSha | None


class _WorkflowVerify(_Payload):
    passed: StrictBool
    tip_sha: CommitSha | None


def _instant(value: datetime) -> datetime | None:
    """The UTC instant `value` names, or None when it carries no offset."""
    return None if value.utcoffset() is None else value.astimezone(UTC)


@dataclass(frozen=True)
class _Row:
    event_id: int
    at: datetime
    task_id: int | None
    phase: str | None


def _merge_finalized(row: _Row, payload: _MergeFinalized) -> LandedCommit | None:
    if payload.state != _LANDED_STATE or payload.merge_sha is None:
        return None
    task_ids = () if row.task_id is None else (row.task_id,)
    return LandedCommit(event_id=row.event_id, at=row.at, commit=payload.merge_sha, task_ids=task_ids)


def _train_merged(row: _Row, payload: _TrainMerged) -> LandedCommit:
    members = (task_id_of(member) for member in payload.member_task_ids)
    return LandedCommit(
        event_id=row.event_id,
        at=row.at,
        commit=payload.merge_commit_sha,
        task_ids=tuple(member for member in members if member is not None),
    )


def _merge_verify(row: _Row, payload: _MergeVerify) -> VerifyVerdict:
    return VerifyVerdict(
        event_id=row.event_id,
        at=row.at,
        kind=VerifyKind.MERGE,
        passed=payload.passed,
        duration_ms=payload.duration_ms,
        commit=payload.merge_sha,
        task_id=row.task_id,
    )


def _workflow_verify(row: _Row, payload: _WorkflowVerify) -> VerifyVerdict:
    return VerifyVerdict(
        event_id=row.event_id,
        at=row.at,
        kind=VerifyKind.TASK,
        passed=payload.passed,
        duration_ms=None,
        commit=payload.tip_sha,
        task_id=row.task_id,
    )


def _phase_change(*, entered: bool) -> Callable[[_Row, None], PhaseChange | None]:
    def read(row: _Row, _payload: None) -> PhaseChange | None:
        if row.task_id is None or not row.phase:
            return None
        return PhaseChange(
            event_id=row.event_id, at=row.at, task_id=row.task_id, phase=row.phase, entered=entered
        )

    return read


@dataclass(frozen=True)
class _StreamType:
    payload: type[_Payload] | None
    read: Callable[[_Row, Any], StreamEvent | None]


_STREAM: Final[Mapping[EventType, _StreamType]] = MappingProxyType({
    EventType.merge_finalized: _StreamType(_MergeFinalized, _merge_finalized),
    EventType.train_merged: _StreamType(_TrainMerged, _train_merged),
    EventType.merge_verify: _StreamType(_MergeVerify, _merge_verify),
    EventType.workflow_verify: _StreamType(_WorkflowVerify, _workflow_verify),
    EventType.phase_enter: _StreamType(None, _phase_change(entered=True)),
    EventType.phase_exit: _StreamType(None, _phase_change(entered=False)),
})


_ModelT = TypeVar('_ModelT', bound=_Payload)


def _validated(model: type[_ModelT], data: Mapping[str, object]) -> _ModelT | None:
    """`model` validated from `data` restricted to its fields, an absent key read as null; None when invalid."""
    try:
        return model.model_validate({name: data.get(name) for name in model.model_fields})
    except ValidationError:
        return None


@contextmanager
def _runs_snapshot(root: Path) -> Iterator[sqlite3.Connection]:
    """One snapshot of runs.db: every query a reader runs in the block reads the same store state.

    A row the read model refuses to decode reads as an unreadable store whose detail names the row
    (shared/src/shared/runs_read/events.py::MalformedEventRow), so the publisher degrades the events
    source loudly rather than the whole pass crashing on it.
    """
    db_path = runs_db(root)
    with read_only(root, db_path, source=Source.EVENTS, store=SqliteStore.RUNS) as conn:
        try:
            yield conn
        except MalformedEventRow as exc:
            raise StoreReadError(
                source=Source.EVENTS,
                relpath=db_path.relative_to(root),
                problem=StoreProblem.UNREADABLE,
                detail=str(exc),
            ) from exc


def _projected(row: EventRow) -> StreamEvent | SkippedRow | None:
    kind = EventType(row.event_type)
    at = _instant(row.timestamp)
    if at is None:
        return SkippedRow(event_id=row.id, event_type=kind, reason=SkipReason.BAD_TIMESTAMP)
    spec = _STREAM[kind]
    parsed = None
    if spec.payload is not None:
        parsed = _validated(spec.payload, row.data)
        if parsed is None:
            return SkippedRow(event_id=row.id, event_type=kind, reason=SkipReason.MALFORMED_PAYLOAD)
    return spec.read(_Row(event_id=row.id, at=at, task_id=task_id_of(row.task_id), phase=row.phase), parsed)


def read_events(root: Path, *, after_id: int, limit: int) -> EventBatch:
    """Up to `limit` rows of the mapped types after `after_id`, projected in id order."""
    if limit < 1:
        raise ValueError(f'limit must be at least 1, got {limit}')
    with _runs_snapshot(root) as conn:
        rows = run_query(conn, events_of_types(_STREAM, after_id=after_id, limit=limit))
    projected = [_projected(row) for row in rows]
    return EventBatch(
        events=tuple(item for item in projected if isinstance(item, StreamEvent)),
        skipped=tuple(item for item in projected if isinstance(item, SkippedRow)),
        cursor=rows[-1].id if rows else after_id,
        has_more=len(rows) == limit,
    )


@dataclass(frozen=True)
class FactoryStatus:
    """Whether the scheduler runs and how long runs.db has been quiet; named as contract.FactoryState's fields."""

    scheduler: SchedulerState
    since: datetime | None
    last_event_at: datetime | None
    idle_seconds: int | None


class _PauseRestored(_Payload):
    reasserted: StrictBool | None


_SCHEDULER_TYPES: Final = (
    EventType.scheduler_paused,
    EventType.scheduler_resumed,
    EventType.scheduler_pause_restored,
)


def _scheduler_after(kind: EventType, data: Mapping[str, object]) -> SchedulerState:
    """A restored pause ends only when the restart recorded that it declined to reassert it."""
    if kind is EventType.scheduler_resumed:
        return SchedulerState.RUNNING
    if kind is EventType.scheduler_pause_restored:
        restored = _validated(_PauseRestored, data)
        if restored is not None and restored.reasserted is False:
            return SchedulerState.RUNNING
    return SchedulerState.PAUSED


def _scheduler_since(rows: list[EventRow]) -> tuple[SchedulerState, datetime | None]:
    scheduler, since = SchedulerState.RUNNING, None
    for row in rows:
        after = _scheduler_after(EventType(row.event_type), row.data)
        if after is not scheduler:
            scheduler, since = after, _instant(row.timestamp)
    return scheduler, since


def read_factory_status(root: Path, *, now: datetime) -> FactoryStatus:
    """The scheduler state folded from every pause and resume, and the quiet time since the newest row."""
    if now.utcoffset() is None:
        raise ValueError(f'now must be timezone-aware, got {now.isoformat()}')
    with _runs_snapshot(root) as conn:
        changes = run_query(conn, events_of_types(_SCHEDULER_TYPES))
        newest = run_query(conn, events_of_any_type(newest_first=True, limit=1))
    scheduler, since = _scheduler_since(changes)
    last_event_at = _instant(newest[0].timestamp) if newest else None
    idle_seconds = (
        None
        if last_event_at is None
        else max(0, math.floor((now - last_event_at).total_seconds()))
    )
    return FactoryStatus(
        scheduler=scheduler, since=since, last_event_at=last_event_at, idle_seconds=idle_seconds
    )


class _ReviewCompleted(_Payload):
    cycle: NonNegativeInt
    blocking_count: NonNegativeInt
    suggestion_count: NonNegativeInt
    by_category: dict[str, NonNegativeInt]


def _review_counts(newest: _ReviewCompleted | None, cycles_total: int) -> ReviewCounts | NotRecorded:
    """The newest valid review's counts; its cycle never under-reports the runs' lifetime total."""
    if newest is None:
        return NOT_RECORDED
    return ReviewCounts(
        cycles=max(newest.cycle, cycles_total),
        blocking_count=newest.blocking_count,
        suggestion_count=newest.suggestion_count,
        by_category=newest.by_category,
    )


def read_review_counts(
    root: Path, task_ids: Iterable[int]
) -> dict[int, ReviewCounts | NotRecorded]:
    """Each requested task's last recorded review counts, or not_recorded when runs.db holds none."""
    requested = sorted(set(task_ids))
    if not requested:
        return {}
    by_text = {str(task_id): task_id for task_id in requested}
    with _runs_snapshot(root) as conn:
        reviews = run_query(conn, events_of_types([EventType.review_completed], task_ids=list(by_text)))
        cycles = run_query(conn, review_cycle_totals(list(by_text)))
    newest: dict[int, _ReviewCompleted] = {}
    for row in reviews:
        parsed = _validated(_ReviewCompleted, row.data)
        if parsed is not None:
            newest[by_text[row.task_id or '']] = parsed
    totals = {by_text[text]: total or 0 for text, total in cycles.items()}
    return {
        task_id: _review_counts(newest.get(task_id), totals.get(task_id, 0)) for task_id in requested
    }
