"""What the schedule's daily fit reads: run times, flake rates, class exposure and catches.

Contract: plans/rotating-merge-test-schedule-prd.md §6.1, §6.3 and §6.5, leaf A3. It feeds
``model.fit_model`` from task 12332's per-test outcome store, the flake ledger and the merge_verify rows.
Synchronous: call it off the loop thread.
"""
from __future__ import annotations

import functools
from collections import defaultdict
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import UTC, date, datetime, timedelta
from enum import StrEnum
from pathlib import Path
from types import MappingProxyType
from typing import Any, Protocol

from shared.project_layout import verify_outcomes_db
from shared.run_events import EventType

from orchestrator.config import LOCAL_VERIFY_HOST_NAME
from orchestrator.flake_ledger import FlakeCallSite, FlakeOccurrenceRow, FlakeVerdict
from orchestrator.main_probe_record import ProbeVerdict
from orchestrator.merge_test_schedule.ledger_ids import LedgerIdIndex
from orchestrator.merge_test_schedule.model import (
    PRICED_CLASSES,
    Catch,
    ClassExposure,
    FileClass,
    FileRun,
    FlakyRed,
    Mode,
    RedSighting,
    joins,
    require_aware,
)
from orchestrator.merge_test_schedule.state import recent_red_rows
from orchestrator.merge_test_schedule_config import MergeTestScheduleConfig
from orchestrator.verify_evidence import RAN_OUTCOMES, Leg, VerifyUnit, module_leg_of
from orchestrator.verify_outcome_store import LOCAL_RUNNER, FileRunTotals, Stage, file_run_totals

#: How long after a red the merge lane's main probe of the task still decides whether the red was main's.
MAIN_PROBE_ANSWER_WINDOW = timedelta(hours=24)
_MERGE_ROLE = 'merge'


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
    events = sources.events
    if events is None:
        return FitInputsUnavailable(FitInputGap.NO_EVENT_STORE, 'no event store, so no merge_verify row can be read')
    since = now - timedelta(days=config.hazard_window_days)
    try:
        rows = events.fetch_events_since(EventType.merge_verify, since, fire_safe=False)
        probe_rows = events.fetch_events_since(EventType.main_probe, since, fire_safe=False)
    except Exception as exc:  # S1: a failed read is a failed fit, never an empty one
        return FitInputsUnavailable(FitInputGap.EVENTS_UNREADABLE, repr(exc))
    counts['merge_verify_rows'] = len(rows)
    verifies = _scheduled_verifies(rows, counts)
    return _exposure(verifies, counts), _catches(verifies, _merge_probes(probe_rows), counts)


@dataclass(frozen=True)
class _ScheduledVerify:
    """One merge_verify row that carries a planned schedule block, parsed once."""

    observed_at: datetime
    task_id: str | None
    passed: bool
    mode: Mode
    new_members: int
    reached_test_verdict: bool
    retry: bool
    by_class: Mapping[FileClass, tuple[int | None, int]]
    failing: tuple[tuple[str, FileClass], ...]
    failing_overflow: int
    request_ids: frozenset[str]
    task_ids: frozenset[str]


def _scheduled_verifies(rows: Sequence[Mapping[str, Any]], counts: dict[str, int]) -> tuple[_ScheduledVerify, ...]:
    parsed: list[_ScheduledVerify] = []
    unreadable = 0
    for row in rows:
        try:
            verify = _parse_verify(row)
        except (KeyError, TypeError, ValueError, AttributeError):
            unreadable += 1
            continue
        if verify is not None:
            parsed.append(verify)
    counts['scheduled_verifies'] = len(parsed)
    counts['rows_unreadable'] = unreadable
    return tuple(parsed)


def _parse_verify(row: Mapping[str, Any]) -> _ScheduledVerify | None:
    data = _mapping(row['data'], 'data')
    block = data.get('schedule')
    if block is None:
        return None
    block = _mapping(block, 'schedule')
    if block['status'] != 'planned':
        return None
    task_id = row.get('task_id')
    task_id = None if task_id is None else str(task_id)
    return _ScheduledVerify(
        observed_at=_as_utc(datetime.fromisoformat(row['timestamp'])),
        task_id=task_id,
        passed=bool(data['passed']),
        mode=Mode(block['mode']),
        new_members=int(block['new_members']),
        reached_test_verdict=_reached_test_verdict(data.get('units')),
        retry=data.get('retry_scope') is not None,
        by_class={
            FileClass(cls): (_optional_int(_mapping(entry, 'by_class entry').get('files')), int(entry['files_run']))
            for cls, entry in _mapping(block['by_class'], 'by_class').items()
        },
        failing=tuple(
            (str(_mapping(entry, 'failing entry')['path']), FileClass(entry['cls'])) for entry in block['failing']
        ),
        failing_overflow=int(block.get('failing_overflow', 0)),
        request_ids=frozenset(str(rid) for rid in data.get('chain_request_ids') or ()),
        task_ids=frozenset(str(tid) for tid in data.get('chain_task_ids') or ()) | (
            frozenset() if task_id is None else frozenset({task_id})
        ),
    )


def _mapping(value: object, what: str) -> Mapping[str, Any]:
    if not isinstance(value, Mapping):
        raise TypeError(f'{what} is {type(value).__name__}, not a mapping')
    return value


def _optional_int(value: object) -> int | None:
    if value is None:
        return None
    if isinstance(value, int | float | str):
        return int(value)
    raise TypeError(f'{value!r} is no count')


def _reached_test_verdict(units: object) -> bool:
    """Whether a module test leg ran: a replay examined no file, and a verify with no units examined none."""
    if units is None:
        return False
    if not isinstance(units, list):
        raise TypeError(f'units is {type(units).__name__}, not a list')
    for unit in (VerifyUnit.from_dict(_mapping(raw, 'unit')) for raw in units):
        leg = module_leg_of(unit.unit)
        if leg is not None and leg[1] is Leg.TEST and unit.outcome in RAN_OUTCOMES:
            return True
    return False


def _exposure(verifies: Sequence[_ScheduledVerify], counts: dict[str, int]) -> tuple[ClassExposure, ...]:
    """§6.1's exposure: each priced class's files the verify ran, times its new members.

    Under log every file runs, so a class exposes all its files; a row written without ``files`` falls back to
    the files the schedule would run, which errs toward a higher hazard.
    """
    rows: list[ClassExposure] = []
    examined = [verify for verify in verifies if verify.reached_test_verdict and not verify.retry]
    for verify in examined:
        for cls, (files, files_run) in verify.by_class.items():
            if cls in PRICED_CLASSES:
                exposed = files if verify.mode is Mode.LOG and files is not None else files_run
                rows.append(ClassExposure(cls, exposed * verify.new_members))
    counts['exposure_verifies'] = len(examined)
    return tuple(rows)


def _merge_probes(rows: Sequence[Mapping[str, Any]]) -> dict[str, list[tuple[datetime, str]]]:
    """Each task's role-merge main_probe answers, oldest first; an unreadable row answers nothing."""
    by_task: defaultdict[str, list[tuple[datetime, str]]] = defaultdict(list)
    for row in rows:
        if row.get('role') != _MERGE_ROLE or row.get('task_id') is None:
            continue
        try:
            answered_at = _as_utc(datetime.fromisoformat(row['timestamp']))
            verdict = str(_mapping(row['data'], 'data')['verdict'])
        except (KeyError, TypeError, ValueError):
            continue
        by_task[str(row['task_id'])].append((answered_at, verdict))
    for answers in by_task.values():
        answers.sort(key=lambda answer: answer[0])
    return by_task


def _is_mains(verify: _ScheduledVerify, probes: Mapping[str, Sequence[tuple[datetime, str]]]) -> bool:
    """The first merge probe of the red's task at or after it, within the answer window, said inherited."""
    if verify.task_id is None:
        return False
    for answered_at, verdict in probes.get(verify.task_id, ()):
        if answered_at < verify.observed_at:
            continue
        return answered_at - verify.observed_at <= MAIN_PROBE_ANSWER_WINDOW and verdict == ProbeVerdict.INHERITED
    return False


def _catches(
    verifies: Sequence[_ScheduledVerify],
    probes: Mapping[str, Sequence[tuple[datetime, str]]],
    counts: dict[str, int],
) -> tuple[Catch, ...]:
    """§6.1's catches: each priced failing file of a red that was not main's, once per joined episode."""
    reds = [verify for verify in verifies if not verify.passed]
    own = [verify for verify in reds if not _is_mains(verify, probes)]
    sightings = sorted(
        (
            (RedSighting(path, verify.observed_at, verify.request_ids, verify.task_ids), cls)
            for verify in own
            for path, cls in verify.failing
            if cls in PRICED_CLASSES
        ),
        key=lambda pair: pair[0].observed_at,
    )
    counted: list[RedSighting] = []
    catches: list[Catch] = []
    for sighting, cls in sightings:
        if not any(joins(earlier, sighting) for earlier in counted):
            counted.append(sighting)
            catches.append(Catch(cls, sighting.file))
    counts['red_verifies'] = len(reds)
    counts['main_red_verifies'] = len(reds) - len(own)
    counts['catch_sightings'] = len(sightings)
    counts['catches'] = len(catches)
    counts['catches_joined'] = len(sightings) - len(catches)
    counts['failing_overflow'] = sum(verify.failing_overflow for verify in reds)
    return tuple(catches)
