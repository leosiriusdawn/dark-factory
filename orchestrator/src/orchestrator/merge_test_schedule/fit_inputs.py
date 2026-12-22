"""What the schedule's daily fit reads: run times, flake rates, class exposure and catches.

Contract: plans/rotating-merge-test-schedule-prd.md §6.1, §6.3 and §6.5, leaf A3. It feeds
``model.fit_model`` from task 12332's per-test outcome store, the flake ledger and the merge_verify rows.
Synchronous: call it off the loop thread.
"""
from __future__ import annotations

import functools
from collections import defaultdict
from collections.abc import Callable, Mapping, Sequence
from dataclasses import asdict, dataclass
from datetime import UTC, date, datetime, time, timedelta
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
from orchestrator.merge_test_schedule.state import flake_observed_at, recent_red_rows
from orchestrator.merge_test_schedule_config import MergeTestScheduleConfig
from orchestrator.verify_evidence import RAN_OUTCOMES, Leg, UnitOutcome, VerifyUnit, module_leg_of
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
class RunTimeCounts:
    """The run-time read: rows the outcome store answered, files timed, and the per-run rows built from them."""

    file_run_rows: int
    files_timed: int
    file_runs: int


@dataclass(frozen=True)
class FlakeCounts:
    """The flake read: local merge-gate isolation passes in the window, those naming no single timed file, and
    those of a file already counted for the same run."""

    flake_rows: int
    flake_rows_unmapped: int
    flake_rows_same_run: int


@dataclass(frozen=True)
class VerifyRowCounts:
    """The merge_verify read: rows read, rows with a planned block, and rows that could not be parsed."""

    merge_verify_rows: int
    scheduled_verifies: int
    rows_unreadable: int


@dataclass(frozen=True)
class ExposureCounts:
    """The verifies whose planned blocks counted as exposure, and the first runs left out of it because a module
    test leg replayed from the verify cache."""

    exposure_verifies: int
    exposure_rows_with_replays: int


@dataclass(frozen=True)
class CatchCounts:
    """The red verifies, those that were main's, their priced sightings, and the catches left after joining."""

    red_verifies: int
    main_red_verifies: int
    catch_sightings: int
    catches: int
    catches_joined: int
    failing_overflow: int


@dataclass(frozen=True)
class HazardCounts:
    verify_rows: VerifyRowCounts
    exposure: ExposureCounts
    catches: CatchCounts


@dataclass(frozen=True)
class FitSourceCounts:
    """What one fit read, stored beside its ``model_fit`` row; every stage's field names are the stored keys.

    ``hazards`` is None when ``fit_hazards`` is off and no event was read; the stored ``fit_hazards`` key says so.
    """

    run_times: RunTimeCounts
    flakes: FlakeCounts
    hazards: HazardCounts | None

    def as_mapping(self) -> dict[str, int]:
        """The flat ``source_counts`` mapping ``state.write_model_fit`` stores."""
        flat: dict[str, int] = {
            'fit_hazards': int(self.hazards is not None), **asdict(self.run_times), **asdict(self.flakes),
        }
        if self.hazards is not None:
            flat |= asdict(self.hazards.verify_rows) | asdict(self.hazards.exposure) | asdict(self.hazards.catches)
        return flat


@dataclass(frozen=True)
class FitInputs:
    file_runs: tuple[FileRun, ...]
    flaky_reds: tuple[FlakyRed, ...]
    exposure: tuple[ClassExposure, ...]
    catches: tuple[Catch, ...]
    counts: FitSourceCounts

    @property
    def source_counts(self) -> Mapping[str, int]:
        return MappingProxyType(self.counts.as_mapping())


def read_fit_inputs(
    sources: FitSources, config: MergeTestScheduleConfig, now: datetime,
) -> FitInputs | FitInputsUnavailable:
    """The four input streams of one fit at *now*, or the gap that keeps the previous fit in force."""
    require_aware('now', now)
    # The outcome store counts runs from 00:00 UTC on the first day, so the flake rows are read from there too.
    window_start = datetime.combine(_utc_day(now - timedelta(days=config.seconds_window_days)), time.min, tzinfo=UTC)
    totals = sources.outcomes.file_run_totals(since=window_start.date(), until=_utc_day(now))
    if totals is None:
        return FitInputsUnavailable(
            FitInputGap.OUTCOMES_UNREADABLE, 'the per-test outcome store could not be read; see its WARNING',
        )
    file_runs, run_counts = _file_runs(totals)
    timed = sorted({run.path for run in file_runs})
    flaky_reds, flake_counts = _flaky_reds(sources.flake_rows(window_start), timed, window_start, now)
    hazards = _HazardInputs(exposure=(), catches=(), counts=None)
    if config.fit_hazards:
        read = _hazard_inputs(sources, config, now)
        if isinstance(read, FitInputsUnavailable):
            return read
        hazards = read
    return FitInputs(
        file_runs=file_runs, flaky_reds=flaky_reds, exposure=hazards.exposure, catches=hazards.catches,
        counts=FitSourceCounts(run_times=run_counts, flakes=flake_counts, hazards=hazards.counts),
    )


def _utc_day(moment: datetime) -> date:
    return moment.astimezone(UTC).date()


def _file_runs(totals: Sequence[FileRunTotals]) -> tuple[tuple[FileRun, ...], RunTimeCounts]:
    kept = [row for row in totals if row.stage is Stage.MERGE and row.runner == LOCAL_RUNNER and row.runs > 0]
    # fit_model takes per-run rows; equal shares under distinct keys keep its mean and run count exact.
    runs = tuple(
        FileRun(row.file, f'share-{share}', row.seconds / row.runs) for row in kept for share in range(row.runs)
    )
    return runs, RunTimeCounts(
        file_run_rows=len(totals), files_timed=len({row.file for row in kept}), file_runs=len(runs),
    )


def _flaky_reds(
    rows: Sequence[FlakeOccurrenceRow],
    timed: Sequence[str],
    window_start: datetime,
    now: datetime,
) -> tuple[tuple[FlakyRed, ...], FlakeCounts]:
    """Each timed file's flaky reds, at most one per run: fit_model divides them by the file's distinct runs.

    The ledger writes one row per flaky test, so two tests of one file flaking in one run are one false red.
    """
    index = LedgerIdIndex(timed)
    kept = [row for row in rows if _is_local_merge_flake(row) and _observed_in(row, window_start, now)]
    reds: list[FlakyRed] = []
    seen: set[tuple[str | None, ...]] = set()
    unmapped = 0
    for row in kept:
        files = index.files_of(row.test_id)
        if len(files) != 1:
            unmapped += 1
            continue
        (path,) = files
        run = _flake_run(path, row)
        if run not in seen:
            seen.add(run)
            reds.append(FlakyRed(path))
    return tuple(reds), FlakeCounts(
        flake_rows=len(kept), flake_rows_unmapped=unmapped, flake_rows_same_run=len(kept) - unmapped - len(reds),
    )


def _flake_run(path: str, row: FlakeOccurrenceRow) -> tuple[str | None, ...]:
    """The file and the run a flaky red was seen in: the merge commit, or without one the task and the moment."""
    if row.merge_sha is not None:
        return (path, row.merge_sha)
    return (path, row.task_id, row.observed_at)


def _is_local_merge_flake(row: FlakeOccurrenceRow) -> bool:
    """A local merge-gate isolation pass; the ledger's local host name equals the outcome store's LOCAL_RUNNER,
    so these rows and the runs they are divided by are one population (a fit_inputs test pins the two names)."""
    return (
        row.call_site == FlakeCallSite.merge_gate
        and row.verdict == FlakeVerdict.passes_in_isolation
        and row.runner == LOCAL_VERIFY_HOST_NAME
    )


def _observed_in(row: FlakeOccurrenceRow, start: datetime, end: datetime) -> bool:
    observed = flake_observed_at(row)
    return observed is not None and start <= observed <= end


def _as_utc(moment: datetime) -> datetime:
    """An event row's naive stamp is read as UTC, the zone the event store writes in."""
    return moment if moment.tzinfo is not None else moment.replace(tzinfo=UTC)


@dataclass(frozen=True)
class _HazardInputs:
    exposure: tuple[ClassExposure, ...]
    catches: tuple[Catch, ...]
    counts: HazardCounts | None


def _hazard_inputs(
    sources: FitSources, config: MergeTestScheduleConfig, now: datetime,
) -> _HazardInputs | FitInputsUnavailable:
    events = sources.events
    if events is None:
        return FitInputsUnavailable(FitInputGap.NO_EVENT_STORE, 'no event store, so no merge_verify row can be read')
    since = now - timedelta(days=config.hazard_window_days)
    try:
        rows = events.fetch_events_since(EventType.merge_verify, since, fire_safe=False)
        probe_rows = events.fetch_events_since(EventType.main_probe, since, fire_safe=False)
    except Exception as exc:  # S1: a failed read is a failed fit, never an empty one
        return FitInputsUnavailable(FitInputGap.EVENTS_UNREADABLE, repr(exc))
    verifies, verify_counts = _scheduled_verifies(rows)
    exposure, exposure_counts = _exposure(verifies)
    catches, catch_counts = _catches(verifies, _merge_probes(probe_rows))
    return _HazardInputs(
        exposure=exposure, catches=catches,
        counts=HazardCounts(verify_rows=verify_counts, exposure=exposure_counts, catches=catch_counts),
    )


@dataclass(frozen=True)
class _ScheduledVerify:
    """One merge_verify row that carries a planned schedule block, parsed once."""

    observed_at: datetime
    task_id: str | None
    passed: bool
    mode: Mode
    new_members: int
    test_leg_ran: bool
    test_leg_replayed: bool
    retry: bool
    by_class: Mapping[FileClass, tuple[int | None, int]]
    failing: tuple[tuple[str, FileClass], ...]
    failing_overflow: int
    request_ids: frozenset[str]
    task_ids: frozenset[str]


def _scheduled_verifies(rows: Sequence[Mapping[str, Any]]) -> tuple[tuple[_ScheduledVerify, ...], VerifyRowCounts]:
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
    return tuple(parsed), VerifyRowCounts(
        merge_verify_rows=len(rows), scheduled_verifies=len(parsed), rows_unreadable=unreadable,
    )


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
    test_legs = _test_leg_outcomes(data.get('units'))
    return _ScheduledVerify(
        observed_at=_as_utc(datetime.fromisoformat(row['timestamp'])),
        task_id=task_id,
        passed=bool(data['passed']),
        mode=Mode(block['mode']),
        new_members=int(block['new_members']),
        test_leg_ran=bool(test_legs & RAN_OUTCOMES),
        test_leg_replayed=UnitOutcome.CACHE_HIT in test_legs,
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


def _test_leg_outcomes(units: object) -> frozenset[UnitOutcome]:
    """The outcomes of the verify's module test legs; a verify with no units lists none."""
    if units is None:
        return frozenset()
    if not isinstance(units, list):
        raise TypeError(f'units is {type(units).__name__}, not a list')
    outcomes: set[UnitOutcome] = set()
    for unit in (VerifyUnit.from_dict(_mapping(raw, 'unit')) for raw in units):
        leg = module_leg_of(unit.unit)
        if leg is not None and leg[1] is Leg.TEST:
            outcomes.add(unit.outcome)
    return frozenset(outcomes)


def _exposure(verifies: Sequence[_ScheduledVerify]) -> tuple[tuple[ClassExposure, ...], ExposureCounts]:
    """§6.1's exposure: each priced class's files the verify ran, times its new members.

    Under log every file runs, so a class exposes all its files; a row written without ``files`` falls back to
    the files the schedule would run, which errs toward a higher hazard. A failed-only retry examined no new file.
    A verify that replayed any module's test leg exposes nothing, even if another module's leg ran: its block
    does not say which classes' files the replayed modules hold, and leaving it out errs toward a higher hazard
    (S1). Such verifies are counted, so the readout shows what the merge cache withholds.
    """
    rows: list[ClassExposure] = []
    first_runs = [verify for verify in verifies if not verify.retry]
    replayed = [verify for verify in first_runs if verify.test_leg_replayed]
    examined = [verify for verify in first_runs if verify.test_leg_ran and not verify.test_leg_replayed]
    for verify in examined:
        for cls, (files, files_run) in verify.by_class.items():
            if cls in PRICED_CLASSES:
                exposed = files if verify.mode is Mode.LOG and files is not None else files_run
                rows.append(ClassExposure(cls, exposed * verify.new_members))
    return tuple(rows), ExposureCounts(exposure_verifies=len(examined), exposure_rows_with_replays=len(replayed))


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
) -> tuple[tuple[Catch, ...], CatchCounts]:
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
    # model.joins needs one file, so each sighting is checked only against its own file's counted catches.
    counted: defaultdict[str, list[RedSighting]] = defaultdict(list)
    catches: list[Catch] = []
    for sighting, cls in sightings:
        same_file = counted[sighting.file]
        if not any(joins(earlier, sighting) for earlier in same_file):
            same_file.append(sighting)
            catches.append(Catch(cls, sighting.file))
    return tuple(catches), CatchCounts(
        red_verifies=len(reds),
        main_red_verifies=len(reds) - len(own),
        catch_sightings=len(sightings),
        catches=len(catches),
        catches_joined=len(sightings) - len(catches),
        failing_overflow=sum(verify.failing_overflow for verify in reds),
    )
