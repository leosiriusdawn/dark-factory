"""What the schedule's daily fit reads: run times, flake rates, class exposure and catches.

Contract: plans/rotating-merge-test-schedule-prd.md §6.1, §6.3 and §6.5, leaf A3. It feeds
``model.fit_model`` from task 12332's per-test outcome store, the flake ledger and the merge_verify rows.
Synchronous: call it off the loop thread.
"""
from __future__ import annotations

import functools
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import UTC, date, datetime, timedelta
from enum import StrEnum
from pathlib import Path
from types import MappingProxyType
from typing import Protocol

from shared.project_layout import verify_outcomes_db
from shared.run_events import EventType

from orchestrator.config import LOCAL_VERIFY_HOST_NAME
from orchestrator.flake_ledger import FlakeCallSite, FlakeOccurrenceRow, FlakeVerdict
from orchestrator.merge_test_schedule.ledger_ids import LedgerIdIndex
from orchestrator.merge_test_schedule.model import (
    Catch,
    ClassExposure,
    FileRun,
    FlakyRed,
    require_aware,
)
from orchestrator.merge_test_schedule.state import recent_red_rows
from orchestrator.merge_test_schedule_config import MergeTestScheduleConfig
from orchestrator.verify_outcome_store import LOCAL_RUNNER, FileRunTotals, Stage, file_run_totals


class OutcomeTotals(Protocol):
    """The shape of ``verify_outcome_store.file_run_totals`` over one store."""

    def file_run_totals(self, *, since: date, until: date) -> Sequence[FileRunTotals] | None: ...


@dataclass(frozen=True)
class OutcomeStore:
    """Task 12332's store at *path*; a missing store answers no rows and is never created."""

    path: Path

    def file_run_totals(self, *, since: date, until: date) -> Sequence[FileRunTotals] | None:
        if not self.path.exists():
            return []
        return file_run_totals(self.path, since=since, until=until)


class EventRows(Protocol):
    """The shape of ``EventStore.fetch_events_since``; an EventStore satisfies it."""

    def fetch_events_since(self, event_type: EventType, since: datetime, *, fire_safe: bool = ...) -> list[dict]: ...


@dataclass(frozen=True)
class FitSources:
    outcomes: OutcomeTotals
    events: EventRows | None
    flake_rows: Callable[[datetime], Sequence[FlakeOccurrenceRow]]

    @classmethod
    def of_project(cls, project_root: Path, events: EventRows | None) -> FitSources:
        """The project's own stores; none of them is created by a read."""
        return cls(
            outcomes=OutcomeStore(verify_outcomes_db(project_root)),
            events=events,
            flake_rows=functools.partial(recent_red_rows, project_root),
        )


class FitInputGap(StrEnum):
    OUTCOMES_UNREADABLE = 'outcomes_unreadable'
    NO_EVENT_STORE = 'no_event_store'
    EVENTS_UNREADABLE = 'events_unreadable'


@dataclass(frozen=True)
class FitInputsUnavailable:
    gap: FitInputGap
    detail: str


@dataclass(frozen=True)
class FitInputs:
    file_runs: tuple[FileRun, ...]
    flaky_reds: tuple[FlakyRed, ...]
    exposure: tuple[ClassExposure, ...]
    catches: tuple[Catch, ...]
    source_counts: Mapping[str, int] = field(default_factory=dict)

    def __post_init__(self) -> None:
        object.__setattr__(self, 'source_counts', MappingProxyType(dict(self.source_counts)))


def read_fit_inputs(
    sources: FitSources, config: MergeTestScheduleConfig, now: datetime,
) -> FitInputs | FitInputsUnavailable:
    """The four input streams of one fit at *now*, or the gap that keeps the previous fit in force."""
    require_aware('now', now)
    window_start = now - timedelta(days=config.seconds_window_days)
    totals = sources.outcomes.file_run_totals(since=_utc_day(window_start), until=_utc_day(now))
    if totals is None:
        return FitInputsUnavailable(
            FitInputGap.OUTCOMES_UNREADABLE, 'the per-test outcome store could not be read; see its WARNING',
        )
    counts: dict[str, int] = {'file_run_rows': len(totals)}
    file_runs = _file_runs(totals, counts)
    timed = sorted({run.path for run in file_runs})
    flaky_reds = _flaky_reds(sources.flake_rows(window_start), timed, window_start, now, counts)
    counts['fit_hazards'] = int(config.fit_hazards)
    exposure: tuple[ClassExposure, ...] = ()
    catches: tuple[Catch, ...] = ()
    if config.fit_hazards:
        hazard_inputs = _hazard_inputs(sources, config, now, counts)
        if isinstance(hazard_inputs, FitInputsUnavailable):
            return hazard_inputs
        exposure, catches = hazard_inputs
    return FitInputs(
        file_runs=file_runs, flaky_reds=flaky_reds, exposure=exposure, catches=catches, source_counts=counts,
    )


def _utc_day(moment: datetime) -> date:
    return moment.astimezone(UTC).date()


def _file_runs(totals: Sequence[FileRunTotals], counts: dict[str, int]) -> tuple[FileRun, ...]:
    kept = [row for row in totals if row.stage is Stage.MERGE and row.runner == LOCAL_RUNNER and row.runs > 0]
    counts['files_timed'] = len({row.file for row in kept})
    # fit_model takes per-run rows; equal shares under distinct keys keep its mean and run count exact.
    runs = tuple(
        FileRun(row.file, f'share-{share}', row.seconds / row.runs) for row in kept for share in range(row.runs)
    )
    counts['file_runs'] = len(runs)
    return runs


def _flaky_reds(
    rows: Sequence[FlakeOccurrenceRow],
    timed: Sequence[str],
    window_start: datetime,
    now: datetime,
    counts: dict[str, int],
) -> tuple[FlakyRed, ...]:
    index = LedgerIdIndex(timed)
    kept = [row for row in rows if _is_local_merge_flake(row) and _observed_in(row, window_start, now)]
    reds: list[FlakyRed] = []
    for row in kept:
        files = index.files_of(row.test_id)
        if len(files) == 1:
            reds.append(FlakyRed(next(iter(files))))
    counts['flake_rows'] = len(kept)
    counts['flake_rows_unmapped'] = len(kept) - len(reds)
    return tuple(reds)


def _is_local_merge_flake(row: FlakeOccurrenceRow) -> bool:
    return (
        row.call_site == FlakeCallSite.merge_gate
        and row.verdict == FlakeVerdict.passes_in_isolation
        and row.runner == LOCAL_VERIFY_HOST_NAME
    )


def _observed_in(row: FlakeOccurrenceRow, start: datetime, end: datetime) -> bool:
    try:
        observed = _as_utc(datetime.fromisoformat(row.observed_at))
    except ValueError:
        return False
    return start <= observed <= end


def _as_utc(moment: datetime) -> datetime:
    """A naive stamp is read as UTC, the zone every store here writes in."""
    return moment if moment.tzinfo is not None else moment.replace(tzinfo=UTC)


def _hazard_inputs(
    sources: FitSources, config: MergeTestScheduleConfig, now: datetime, counts: dict[str, int],
) -> tuple[tuple[ClassExposure, ...], tuple[Catch, ...]] | FitInputsUnavailable:
    return (), ()
