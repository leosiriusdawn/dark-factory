"""The schedule readout's read-only reads (task 12430; plans/rotating-merge-test-schedule-prd.md §6.5).

Every read here leaves the stores as it found them. runs.db is queried through a ``mode=ro`` connection
rather than through EventStore or the flake ledger's readers, whose opening provisions a schema; the schedule
store is read through state.py's public readers, which never create it. A store that does not exist reads as
no rows. Any fault of a read that ran raises ReadoutReadError, so the readout never prints a figure computed
from a partial read.
"""
from __future__ import annotations

import asyncio
import dataclasses
import json
import sqlite3
from collections.abc import Mapping, Sequence
from contextlib import closing
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import TYPE_CHECKING, Any

from shared.project_layout import runs_db, verify_outcomes_db
from shared.run_events import EventType

from orchestrator.config import LOCAL_VERIFY_HOST_NAME
from orchestrator.flake_ledger import FlakeOccurrenceRow
from orchestrator.merge_test_schedule.model import ModelFit, require_aware
from orchestrator.merge_test_schedule.negative_value import NegativeValueLists, negative_value_lists
from orchestrator.merge_test_schedule.plan import ScheduleUnavailable, ScheduleUnavailableReason
from orchestrator.merge_test_schedule.replay import (
    REPLAY_COMMAND,
    MalformedReplayRecord,
    ReplayRecord,
    replay_records,
)
from orchestrator.merge_test_schedule.state import (
    LeakRow,
    MainMove,
    ModeState,
    ScheduleStore,
    WouldLeakRow,
    read_leaks,
    read_mode_state,
    read_model_fit,
    read_model_fits,
    read_newest_moves,
    read_would_leaks,
    schedule_db_path,
)
from orchestrator.merge_test_schedule_config import MergeTestScheduleConfig
from orchestrator.offline_lane_episode_state import EpisodeStore
from orchestrator.verify_outcome_store import LOCAL_RUNNER, Stage

if TYPE_CHECKING:
    from orchestrator.config import OrchestratorConfig


class ReadoutReadError(Exception):
    """A store the readout reads could not be read, or held a row it cannot decode."""


@dataclass(frozen=True)
class ReadWindow:
    """The readout's window, [start, end)."""

    start: datetime
    end: datetime

    def __post_init__(self) -> None:
        require_aware('ReadWindow.start', self.start)
        require_aware('ReadWindow.end', self.end)
        if self.start >= self.end:
            raise ValueError(f'ReadWindow: start {self.start} is not before end {self.end}')

    def text(self) -> str:
        return f'[{self.start.isoformat()}, {self.end.isoformat()})'

    def holds(self, moment: datetime) -> bool:
        return self.start <= moment < self.end


@dataclass(frozen=True)
class ReasonSeconds:
    files: int
    seconds: float


@dataclass(frozen=True)
class ScheduleBlock:
    """One merge_verify row's ``schedule`` block (record.py::schedule_block), with the row's own facts."""

    row_id: int
    timestamp: datetime
    task_id: str | None
    runner: str | None
    merge_sha: str | None
    passed: bool | None
    attempt: int | None
    run_key: str
    status: str
    mode: str
    reason: str | None
    fit_id: int | None
    cursor: int | None
    new_members: int | None
    by_reason: Mapping[str, ReasonSeconds]
    bound_deficit_seconds: float
    root_input_changed: bool
    helper_changed: tuple[str, ...]
    remote_report: Mapping[str, Any] | None

    @property
    def planned(self) -> bool:
        return self.status == 'planned'

    @property
    def remote(self) -> bool:
        return self.runner != LOCAL_VERIFY_HOST_NAME

    @property
    def run_seconds(self) -> float:
        """The fitted seconds of the files the plan ran, over every run reason."""
        return sum(entry.seconds for entry in self.by_reason.values())

    @property
    def digest_matched(self) -> bool:
        return self.remote_report is not None and self.remote_report.get('digest_matched') is True


_BLOCK_STATUSES = frozenset({'planned', 'unavailable'})


def _event_time(text: object, row_id: int) -> datetime:
    try:
        moment = datetime.fromisoformat(str(text))
    except ValueError as exc:
        raise ReadoutReadError(f'events row {row_id}: timestamp {text!r} does not parse') from exc
    return moment if moment.tzinfo is not None else moment.replace(tzinfo=UTC)


class _BlockFields:
    """Typed reads of one block's keys, each failure naming the row and the key."""

    def __init__(self, row_id: int, block: Mapping[str, Any]) -> None:
        self._row_id = row_id
        self._block = block

    def fail(self, key: str, why: str) -> ReadoutReadError:
        return ReadoutReadError(f'merge_verify row {self._row_id}: schedule.{key} {why}')

    def get(self, key: str, kind: type | tuple[type, ...], *, optional: bool = False) -> Any:
        if key not in self._block:
            if optional:
                return None
            raise self.fail(key, 'is missing')
        value = self._block[key]
        if value is None and optional:
            return None
        if isinstance(value, bool) and kind in (int, float, (int, float)):
            raise self.fail(key, f'is {value!r}, not a number')
        if not isinstance(value, kind):
            raise self.fail(key, f'is {value!r}')
        return value

    def by_reason(self) -> dict[str, ReasonSeconds]:
        raw = self.get('by_reason', dict)
        entries: dict[str, ReasonSeconds] = {}
        for reason, entry in raw.items():
            if not isinstance(entry, dict):
                raise self.fail(f'by_reason.{reason}', f'is {entry!r}')
            files, seconds = entry.get('files'), entry.get('seconds')
            if type(files) is not int or isinstance(seconds, bool) or not isinstance(seconds, (int, float)):
                raise self.fail(f'by_reason.{reason}', f'is {entry!r}')
            entries[str(reason)] = ReasonSeconds(files=files, seconds=float(seconds))
        return entries


def _schedule_block(row_id: int, timestamp: datetime, task_id: str | None, data: Mapping[str, Any]) -> ScheduleBlock:
    raw = data['schedule']
    if not isinstance(raw, dict):
        raise ReadoutReadError(f'merge_verify row {row_id}: schedule is {raw!r}, not a block')
    fields = _BlockFields(row_id, raw)
    status = fields.get('status', str)
    if status not in _BLOCK_STATUSES:
        raise fields.fail('status', f'is {status!r}')
    planned = status == 'planned'
    helper = fields.get('helper_changed', list) if planned else []
    if not all(isinstance(module, str) for module in helper):
        raise fields.fail('helper_changed', f'is {helper!r}')
    return ScheduleBlock(
        row_id=row_id,
        timestamp=timestamp,
        task_id=task_id,
        runner=data.get('runner') if isinstance(data.get('runner'), str) else None,
        merge_sha=data.get('merge_sha') if isinstance(data.get('merge_sha'), str) else None,
        passed=data.get('passed') if isinstance(data.get('passed'), bool) else None,
        attempt=data.get('attempt') if type(data.get('attempt')) is int else None,
        run_key=fields.get('run_key', str),
        status=status,
        mode=fields.get('mode', str),
        reason=None if planned else fields.get('reason', str),
        fit_id=fields.get('fit_id', int) if planned else None,
        cursor=fields.get('cursor', int) if planned else None,
        new_members=fields.get('new_members', int) if planned else None,
        by_reason=fields.by_reason() if planned else {},
        bound_deficit_seconds=float(fields.get('bound_deficit_seconds', (int, float))) if planned else 0.0,
        root_input_changed=fields.get('root_input_changed', bool) if planned else False,
        helper_changed=tuple(helper),
        remote_report=fields.get('remote_report', dict, optional=True) if planned else None,
    )


@dataclass(frozen=True)
class EventRow:
    row_id: int
    timestamp: datetime
    task_id: str | None
    data: Mapping[str, Any]


def _connect_ro(path: Path) -> sqlite3.Connection:
    return sqlite3.connect(f'{path.resolve().as_uri()}?mode=ro', uri=True)


def read_events(project_root: Path, event_type: EventType | str, window: ReadWindow) -> tuple[EventRow, ...]:
    """The window's events of *event_type*, oldest first; none when runs.db does not exist."""
    path = runs_db(project_root)
    if not path.exists():
        return ()
    name = event_type.value if isinstance(event_type, EventType) else event_type
    try:
        with closing(_connect_ro(path)) as conn:
            rows = conn.execute(
                'SELECT id, timestamp, task_id, data FROM events '
                'WHERE event_type = ? AND timestamp >= ? AND timestamp < ? ORDER BY id',
                (name, window.start.astimezone(UTC).isoformat(), window.end.astimezone(UTC).isoformat()),
            ).fetchall()
    except sqlite3.Error as exc:
        raise ReadoutReadError(f'{path}: events: {exc}') from exc
    events = []
    for row_id, timestamp, task_id, data in rows:
        try:
            parsed = json.loads(data) if data else {}
        except ValueError as exc:
            raise ReadoutReadError(f'events row {row_id}: data is not JSON: {exc}') from exc
        if not isinstance(parsed, dict):
            raise ReadoutReadError(f'events row {row_id}: data is {parsed!r}, not an object')
        events.append(EventRow(row_id, _event_time(timestamp, row_id), task_id, parsed))
    return tuple(events)


def schedule_blocks(rows: Sequence[EventRow]) -> tuple[ScheduleBlock, ...]:
    """The blocks of the merge_verify *rows* that carry one; a row from before the producer carries none."""
    return tuple(
        _schedule_block(row.row_id, row.timestamp, row.task_id, row.data) for row in rows if 'schedule' in row.data
    )


@dataclass(frozen=True)
class Landing:
    """A landed request: its first merge_finalized row with state 'done' (the evidence file's M3 rule)."""

    request_id: str
    landed_at: datetime


def landings(rows: Sequence[EventRow]) -> tuple[Landing, ...]:
    """The distinct landed request ids of the merge_finalized *rows*, oldest landing first."""
    first: dict[str, Landing] = {}
    for row in rows:
        request_id = row.data.get('request_id')
        if row.data.get('state') != 'done' or not isinstance(request_id, str):
            continue
        if request_id not in first or row.timestamp < first[request_id].landed_at:
            first[request_id] = Landing(request_id, row.timestamp)
    return tuple(sorted(first.values(), key=lambda landing: (landing.landed_at, landing.request_id)))


#: The most main_move rows one readout reads; a window holding more is a read error, never a shorter window.
MOVE_CAP = 20_000


def _window_moves(moves: Sequence[MainMove], window: ReadWindow, cap: int) -> tuple[MainMove, ...]:
    """The window's moves oldest first, from *moves* newest first; refuses a capped read that ends inside it."""
    if len(moves) >= cap and moves[-1].moved_at >= window.start:
        raise ReadoutReadError(
            f'main_move: the newest {cap} moves reach back only to {moves[-1].moved_at.isoformat()}, '
            f'inside the window {window.text()}',
        )
    return tuple(move for move in reversed(moves) if window.holds(move.moved_at))


def _checked(result: Any, what: str) -> Any:
    if isinstance(result, ScheduleUnavailable):
        raise ReadoutReadError(f'{what}: {result.reason.value}: {result.detail}')
    return result


@dataclass(frozen=True)
class BreachEntry:
    """One left-out file a merge_schedule_bound_breach event lists (record.py::_announce_breach)."""

    path: str
    uncovered: int | None
    bound: int


@dataclass(frozen=True)
class BreachEvent:
    row_id: int
    timestamp: datetime
    run_key: str
    tip_commit: str
    entries: tuple[BreachEntry, ...]


def _breach_entry(row_id: int, index: int, raw: object) -> BreachEntry:
    if isinstance(raw, dict):
        path, uncovered, bound = raw.get('path'), raw.get('uncovered'), raw.get('bound')
        if isinstance(path, str) and (uncovered is None or type(uncovered) is int) and type(bound) is int:
            return BreachEntry(path=path, uncovered=uncovered, bound=bound)
    raise ReadoutReadError(f'merge_schedule_bound_breach row {row_id}: breaches[{index}] is {raw!r}')


def breach_events(rows: Sequence[EventRow]) -> tuple[BreachEvent, ...]:
    """The merge_schedule_bound_breach *rows*, each entry typed; a row that does not parse is a read error."""
    events = []
    for row in rows:
        run_key, tip, listed = row.data.get('run_key'), row.data.get('tip_commit'), row.data.get('breaches')
        if not isinstance(run_key, str) or not isinstance(tip, str) or not isinstance(listed, list):
            raise ReadoutReadError(f'merge_schedule_bound_breach row {row.row_id}: data is {dict(row.data)!r}')
        entries = tuple(_breach_entry(row.row_id, index, raw) for index, raw in enumerate(listed))
        events.append(BreachEvent(row.row_id, row.timestamp, run_key, tip, entries))
    return tuple(events)


#: The event type leaf B1 (task 12435) writes for each control run (PRD §6.6, §6.11); not yet an EventType.
CONTROL_RUN_EVENT = 'control_run'


@dataclass(frozen=True)
class ControlRun:
    seconds: float
    over_budget: bool


@dataclass(frozen=True)
class ControlRuns:
    """The window's control_run rows with PRD §6.6's ``seconds`` and ``over_budget``; any other row is unreadable."""

    runs: tuple[ControlRun, ...]
    unreadable: int


def control_runs(rows: Sequence[EventRow]) -> ControlRuns:
    runs = []
    unreadable = 0
    for row in rows:
        seconds, over = row.data.get('seconds'), row.data.get('over_budget')
        if isinstance(seconds, bool) or not isinstance(seconds, (int, float)) or not isinstance(over, bool):
            unreadable += 1
            continue
        runs.append(ControlRun(seconds=float(seconds), over_budget=over))
    return ControlRuns(runs=tuple(runs), unreadable=unreadable)


@dataclass(frozen=True)
class OutcomeRun:
    """One local merge-stage verify run of task 12332's outcome store: each file it executed, with its seconds."""

    run_key: str
    sha: str | None
    recorded_at: datetime
    files: Mapping[str, float]


_OUTCOME_RUNS = (
    'SELECT r.id, r.run_key, r.sha, r.recorded_at, f.path, SUM(fr.seconds) '
    'FROM verify_run r JOIN test_file_run fr ON fr.run = r.id JOIN test_file f ON f.id = fr.file '
    'WHERE r.stage = ? AND r.runner = ? AND r.recorded_at >= ? AND r.recorded_at < ? '
    'GROUP BY r.id, f.id ORDER BY r.id, f.path'
)


def _stamp(moment: datetime) -> str:
    """verify_outcome_store.py's own stamp format, so the window compares as text."""
    return moment.astimezone(UTC).isoformat(timespec='microseconds')


def read_outcome_runs(project_root: Path, window: ReadWindow) -> tuple[OutcomeRun, ...]:
    """The window's local merge-stage runs, oldest first; none when the store does not exist."""
    path = verify_outcomes_db(project_root)
    if not path.exists():
        return ()
    try:
        with closing(_connect_ro(path)) as conn:
            rows = conn.execute(
                _OUTCOME_RUNS, (Stage.MERGE.value, LOCAL_RUNNER, _stamp(window.start), _stamp(window.end)),
            ).fetchall()
    except sqlite3.Error as exc:
        raise ReadoutReadError(f'{path}: verify_run: {exc}') from exc
    runs: dict[int, tuple[str, str | None, str, dict[str, float]]] = {}
    for run_id, run_key, sha, recorded_at, file, seconds in rows:
        runs.setdefault(run_id, (run_key, sha, recorded_at, {}))[3][file] = float(seconds)
    out = []
    for run_id, (run_key, sha, recorded_at, files) in runs.items():
        try:
            moment = datetime.fromisoformat(recorded_at)
        except ValueError as exc:
            raise ReadoutReadError(f'{path}: verify_run {run_id}: recorded_at {recorded_at!r}') from exc
        out.append(OutcomeRun(run_key=run_key, sha=sha, recorded_at=moment, files=files))
    return tuple(out)


def read_replays(project_root: Path, window: ReadWindow) -> tuple[ReplayRecord, ...]:
    """The replay records started in the window, oldest first, through replay.replay_records."""
    try:
        records = replay_records(project_root)
    except MalformedReplayRecord as exc:
        raise ReadoutReadError(str(exc)) from exc
    return tuple(record for record in records if window.holds(record.started_at))


_FLAKE_ROWS = (
    'SELECT id, observed_at, test_id, project_id, verdict, call_site, runner, merge_sha, task_id, psi_cpu_some10, '
    'detail, failing_host, rerun_host FROM flake_occurrence WHERE observed_at >= ? ORDER BY observed_at, id'
)
_OPEN_OWNERS = 'SELECT test_id, owner_task_id FROM flake_debt WHERE resolved_at IS NULL AND owner_task_id IS NOT NULL'


def _runs_db_rows(project_root: Path, what: str, sql: str, args: tuple[Any, ...]) -> list[tuple[Any, ...]]:
    """Rows of a mode=ro query of runs.db; none when it or the table does not exist (the ledger is provisioned
    lazily, so a runs.db without its tables is a project whose ledger never wrote)."""
    path = runs_db(project_root)
    if not path.exists():
        return []
    try:
        with closing(_connect_ro(path)) as conn:
            present = conn.execute("SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = ?", (what,)).fetchone()
            return [] if present is None else conn.execute(sql, args).fetchall()
    except sqlite3.Error as exc:
        raise ReadoutReadError(f'{path}: {what}: {exc}') from exc


def read_flake_rows(project_root: Path, since: datetime) -> tuple[FlakeOccurrenceRow, ...]:
    """The flake ledger's rows since *since*, oldest first, read without the ledger's provisioning reader."""
    stamp = since.astimezone(UTC).isoformat()
    return tuple(
        FlakeOccurrenceRow(
            id=row[0], observed_at=row[1], test_id=row[2], project_id=row[3], verdict=row[4], call_site=row[5],
            runner=row[6], merge_sha=row[7], task_id=row[8], psi_cpu_some10=row[9], detail=row[10],
            failing_host=row[11], rerun_host=row[12],
        )
        for row in _runs_db_rows(project_root, 'flake_occurrence', _FLAKE_ROWS, (stamp,))
    )


def read_open_owners(project_root: Path) -> dict[str, str]:
    """Each open flake debt's owner task, by test id."""
    return {str(test_id): str(owner) for test_id, owner in _runs_db_rows(project_root, 'flake_debt', _OPEN_OWNERS, ())}


def read_replay_owners(project_root: Path, now: datetime) -> dict[str, str]:
    """The covering task of each node in the lane's merge-schedule-replay episodes, read strictly: a record
    the lane would read as empty is a read error here, never an absence of owners."""
    try:
        records = EpisodeStore(project_root, clock=lambda: now).strict_records()
    except ValueError as exc:
        raise ReadoutReadError(f'offline lane episodes: {exc}') from exc
    record = records.get(REPLAY_COMMAND)
    if record is None:
        return {}
    return {
        node: episode.covering_task_id
        for node, episode in record.episodes.items()
        if episode.covering_task_id is not None
    }


@dataclass(frozen=True)
class MarkEvidence:
    """What the turn-on marks are judged on; a subset of ReadoutEvidence, read with no git work."""

    window: ReadWindow
    schedule: MergeTestScheduleConfig
    blocks: tuple[ScheduleBlock, ...]
    fits: Mapping[int, ModelFit]
    landings: tuple[Landing, ...]
    #: The would-leaks observed in the window, in write order.
    would_leaks: tuple[WouldLeakRow, ...]
    #: Would-leaks with no observed time (written before the column existed), which no window can place.
    untimed_would_leaks: int
    #: The window's main_move rows, oldest first.
    moves: tuple[MainMove, ...]
    breaches: tuple[BreachEvent, ...]
    #: The replay records started in the window, oldest first.
    replays: tuple[ReplayRecord, ...]
    #: The covering task of each node the lane's merge-schedule-replay episodes hold.
    replay_owners: Mapping[str, str]
    #: Each open flake debt's owner task, by test id.
    open_owners: Mapping[str, str]


@dataclass(frozen=True)
class ReadoutEvidence:
    marks: MarkEvidence
    leaks: tuple[LeakRow, ...]
    mode_state: ModeState
    #: The newest stored fit; None when no fit is stored.
    newest_fit: ModelFit | None
    outcome_runs: tuple[OutcomeRun, ...]
    controls: ControlRuns
    #: D14's lists at main's head; None when no fit is stored.
    negative_value: NegativeValueLists | ScheduleUnavailable | None = None


async def _read_marks(project_root: Path, schedule: MergeTestScheduleConfig, window: ReadWindow) -> MarkEvidence:
    store = ScheduleStore(schedule_db_path(project_root))
    blocks = schedule_blocks(read_events(project_root, EventType.merge_verify, window))
    fit_ids = {block.fit_id for block in blocks if block.fit_id is not None}
    fits = _checked(await read_model_fits(store, fit_ids), 'model fits')
    try:
        rows = await read_would_leaks(store)
    except (sqlite3.Error, ValueError, TypeError) as exc:
        raise ReadoutReadError(f'{store.path}: would_leak: {exc!r}') from exc
    moves = _checked(await read_newest_moves(store, MOVE_CAP), 'main moves')
    return MarkEvidence(
        window=window,
        schedule=schedule,
        blocks=blocks,
        fits=fits,
        landings=landings(read_events(project_root, EventType.merge_finalized, window)),
        would_leaks=tuple(row for row in rows if row.observed_at is not None and window.holds(row.observed_at)),
        untimed_would_leaks=sum(1 for row in rows if row.observed_at is None),
        moves=_window_moves(moves, window, MOVE_CAP),
        breaches=breach_events(read_events(project_root, EventType.merge_schedule_bound_breach, window)),
        replays=read_replays(project_root, window),
        replay_owners=read_replay_owners(project_root, window.end),
        open_owners=read_open_owners(project_root),
    )


def read_mark_evidence(project_root: Path, schedule: MergeTestScheduleConfig, window: ReadWindow) -> MarkEvidence:
    """The marks' evidence; synchronous, so call it with no running event loop."""
    return asyncio.run(_read_marks(project_root, schedule, window))


def _newest_fit(result: ModelFit | ScheduleUnavailable) -> ModelFit | None:
    if isinstance(result, ScheduleUnavailable) and result.reason is ScheduleUnavailableReason.NO_MODEL_FIT:
        return None
    return _checked(result, 'newest model fit')


async def _read_readout(project_root: Path, schedule: MergeTestScheduleConfig, window: ReadWindow) -> ReadoutEvidence:
    marks = await _read_marks(project_root, schedule, window)
    store = ScheduleStore(schedule_db_path(project_root))
    return ReadoutEvidence(
        marks=marks,
        leaks=_checked(await read_leaks(store), 'leaks'),
        mode_state=_checked(await read_mode_state(store), 'mode state'),
        newest_fit=_newest_fit(await read_model_fit(store)),
        outcome_runs=read_outcome_runs(project_root, window),
        controls=control_runs(read_events(project_root, CONTROL_RUN_EVENT, window)),
    )


def read_readout_evidence(project_root: Path, config: OrchestratorConfig, window: ReadWindow) -> ReadoutEvidence:
    """Every section's evidence; synchronous, so call it with no running event loop.

    D14's lists plan main's head in git, which the marks' evidence never does.
    """
    schedule = config.merge_test_schedule
    evidence = asyncio.run(_read_readout(project_root, schedule, window))
    if evidence.newest_fit is None:
        return evidence
    flake_rows = read_flake_rows(project_root, window.end - timedelta(days=schedule.older_red_days))
    lists = negative_value_lists(
        project_root, config, evidence.newest_fit, flake_rows, evidence.marks.open_owners, window.end,
    )
    return dataclasses.replace(evidence, negative_value=lists)
