"""The schedule readout's read-only reads (task 12430; plans/rotating-merge-test-schedule-prd.md §6.5).

Every read here leaves the stores as it found them. runs.db is read through shared.runs_read (contract C5:
read_runs_db opens it ``mode=ro``), never through EventStore or the flake ledger's readers, whose opening
provisions a schema; verify_outcomes.db through a ``mode=ro`` connection; the schedule store through state.py's
public readers, which never create it. A store that does not exist reads as no rows. Any fault of a read that
ran raises ReadoutReadError, so the readout never prints a figure computed from a partial read.

runs.db is read synchronously before any event loop starts: shared.runs_read refuses a thread running one
(INV-8), and the schedule store's readers are coroutines run under asyncio.run afterwards.
"""
from __future__ import annotations

import asyncio
import dataclasses
import posixpath
import sqlite3
from collections.abc import Iterable, Mapping, Sequence
from contextlib import closing
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import TYPE_CHECKING, Any, TypeVar

from shared.project_layout import runs_db, verify_outcomes_db
from shared.run_events import EventType
from shared.runs_read.events import EventRow, MalformedEventRow, decode_event_row, events_of_types
from shared.runs_read.query import Absent, RunsQuery, Unreadable, producer_timestamp, read_runs_db

from orchestrator.config import LOCAL_VERIFY_HOST_NAME
from orchestrator.flake_ledger import FlakeOccurrenceRow
from orchestrator.merge_test_schedule.leaks import LeakRow
from orchestrator.merge_test_schedule.model import ModelFit, RunReason, require_aware
from orchestrator.merge_test_schedule.negative_value import NegativeValueLists, negative_value_lists
from orchestrator.merge_test_schedule.plan import ScheduleUnavailable, ScheduleUnavailableReason
from orchestrator.merge_test_schedule.replay import (
    REPLAY_COMMAND,
    MalformedReplayRecord,
    ReplayRecord,
    replay_records,
)
from orchestrator.merge_test_schedule.state import (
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
from orchestrator.verify_cache.audit_nodes import NODE_SEPARATOR, PytestNode, parse_node
from orchestrator.verify_outcome_store import LOCAL_RUNNER, Stage

if TYPE_CHECKING:
    from orchestrator.config import OrchestratorConfig

T = TypeVar('T')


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
    by_reason: Mapping[RunReason, ReasonSeconds]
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

    def by_reason(self) -> dict[RunReason, ReasonSeconds]:
        """The run files' fitted seconds by run reason, each key parsed into RunReason at this boundary."""
        raw = self.get('by_reason', dict)
        entries: dict[RunReason, ReasonSeconds] = {}
        for reason, entry in raw.items():
            try:
                parsed = RunReason(reason)
            except ValueError:
                raise self.fail(f'by_reason.{reason}', 'is not a run reason') from None
            if not isinstance(entry, dict):
                raise self.fail(f'by_reason.{reason}', f'is {entry!r}')
            files, seconds = entry.get('files'), entry.get('seconds')
            if type(files) is not int or isinstance(seconds, bool) or not isinstance(seconds, (int, float)):
                raise self.fail(f'by_reason.{reason}', f'is {entry!r}')
            entries[parsed] = ReasonSeconds(files=files, seconds=float(seconds))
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
    runner, merge_sha, passed, attempt = data.get('runner'), data.get('merge_sha'), data.get('passed'), data.get('attempt')
    return ScheduleBlock(
        row_id=row_id,
        timestamp=timestamp,
        task_id=task_id,
        runner=runner if isinstance(runner, str) else None,
        merge_sha=merge_sha if isinstance(merge_sha, str) else None,
        passed=passed if isinstance(passed, bool) else None,
        attempt=attempt if type(attempt) is int else None,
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


def _connect_ro(path: Path) -> sqlite3.Connection:
    return sqlite3.connect(f'{path.resolve().as_uri()}?mode=ro', uri=True)


def _read_runs(project_root: Path, what: str, query: RunsQuery[T]) -> T | None:
    """*query* over runs.db through shared.runs_read.read_runs_db; None when runs.db does not exist.

    An unreadable store, a schema older than the query and a row runs_read cannot decode are read errors.
    """
    path = runs_db(project_root)
    try:
        result = read_runs_db(path, query)
    except MalformedEventRow as exc:
        raise ReadoutReadError(f'{path}: {what}: {exc}') from exc
    if isinstance(result, Absent):
        return None
    if isinstance(result, Unreadable):
        raise ReadoutReadError(f'{result.path}: {what}: {result.reason} ({result.error_type})')
    return result.value


def _when_absent(table: str, empty: T) -> RunsQuery[T]:
    """The last variant of a query whose table a lazily provisioned producer may not have created yet: *empty*
    when *table* does not exist, a read error when it exists but lacks a column the earlier variants need."""

    def decode(rows: Sequence[sqlite3.Row]) -> T:
        if rows[0]['n']:
            raise ReadoutReadError(f'runs.db {table}: the table is older than the columns the readout reads')
        return empty

    return RunsQuery(
        sql="SELECT COUNT(*) AS n FROM sqlite_master WHERE type = 'table' AND name = ?", params=(table,),
        decode=decode,
    )


def _aware(rows: Sequence[EventRow] | None) -> tuple[EventRow, ...]:
    """*rows*, each refused unless its timestamp carries an offset: the producers always write one
    (shared.runs_read.query.parse_producer_timestamp), so a naive one is never guessed to be UTC."""
    for row in rows or ():
        if row.timestamp.utcoffset() is None:
            raise ReadoutReadError(f'events row {row.id}: timestamp {row.timestamp.isoformat()} carries no offset')
    return tuple(rows or ())


def read_events(project_root: Path, event_type: EventType, window: ReadWindow) -> tuple[EventRow, ...]:
    """The window's events of *event_type*, oldest first, through runs_read.events_of_types; none when runs.db
    does not exist."""
    query = events_of_types([event_type], since=window.start, until=window.end)
    return _aware(_read_runs(project_root, f'events ({event_type.value})', query))


#: The columns shared.runs_read.events.decode_event_row reads.
_EVENT_COLUMNS = 'id, timestamp, run_id, task_id, event_type, phase, data, duration_ms'


def _decode_events(rows: Sequence[sqlite3.Row]) -> list[EventRow]:
    return [decode_event_row(row) for row in rows]


def read_untyped_events(project_root: Path, event_type: str, window: ReadWindow) -> tuple[EventRow, ...]:
    """The window's events of *event_type*, a type not yet declared in EventType, which events_of_types
    refuses; decoded by runs_read's own decode_event_row."""
    query = RunsQuery(
        sql=f'SELECT {_EVENT_COLUMNS} FROM events WHERE event_type = ? AND timestamp >= ? AND timestamp < ? ORDER BY id',
        params=(event_type, producer_timestamp(window.start), producer_timestamp(window.end)),
        decode=_decode_events,
    )
    return _aware(_read_runs(project_root, f'events ({event_type})', query))


def schedule_blocks(rows: Sequence[EventRow]) -> tuple[ScheduleBlock, ...]:
    """The blocks of the merge_verify *rows* that carry one; a row from before the producer carries none."""
    return tuple(
        _schedule_block(row.id, row.timestamp, row.task_id, row.data) for row in rows if 'schedule' in row.data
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


def _checked(result: T | ScheduleUnavailable, what: str) -> T:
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
            raise ReadoutReadError(f'merge_schedule_bound_breach row {row.id}: data is {dict(row.data)!r}')
        entries = tuple(_breach_entry(row.id, index, raw) for index, raw in enumerate(listed))
        events.append(BreachEvent(row.id, row.timestamp, run_key, tip, entries))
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


#: The flake_occurrence columns every ledger schema has; failing_host and rerun_host came later.
_FLAKE_COLUMNS = (
    'id', 'observed_at', 'test_id', 'project_id', 'verdict', 'call_site', 'runner', 'merge_sha', 'task_id',
    'psi_cpu_some10', 'detail',
)
_FLAKE_HOSTS = ('failing_host', 'rerun_host')


def _decode_flake_rows(rows: Sequence[sqlite3.Row]) -> tuple[FlakeOccurrenceRow, ...]:
    return tuple(
        FlakeOccurrenceRow(
            id=row['id'], observed_at=row['observed_at'], test_id=row['test_id'], project_id=row['project_id'],
            verdict=row['verdict'], call_site=row['call_site'], runner=row['runner'], merge_sha=row['merge_sha'],
            task_id=row['task_id'], psi_cpu_some10=row['psi_cpu_some10'], detail=row['detail'],
            failing_host=row['failing_host'], rerun_host=row['rerun_host'],
        )
        for row in rows
    )


def read_flake_rows(project_root: Path, since: datetime) -> tuple[FlakeOccurrenceRow, ...]:
    """The flake ledger's rows since *since*, oldest first, read without the ledger's provisioning reader.

    A ledger older than the host columns reads them as None; a runs.db the ledger never wrote reads as none.
    """
    rest = 'FROM flake_occurrence WHERE observed_at >= ? ORDER BY observed_at, id'
    params = (producer_timestamp(since),)
    base = ', '.join(_FLAKE_COLUMNS)
    query = RunsQuery(
        sql=f'SELECT {base}, {", ".join(_FLAKE_HOSTS)} {rest}', params=params, decode=_decode_flake_rows,
        requires_columns={'flake_occurrence': frozenset((*_FLAKE_COLUMNS, *_FLAKE_HOSTS))},
        fallback=RunsQuery(
            sql=f'SELECT {base}, NULL AS failing_host, NULL AS rerun_host {rest}', params=params,
            decode=_decode_flake_rows, requires_columns={'flake_occurrence': frozenset(_FLAKE_COLUMNS)},
            fallback=_when_absent('flake_occurrence', ()),
        ),
    )
    return _read_runs(project_root, 'flake_occurrence', query) or ()


def _decode_owners(rows: Sequence[sqlite3.Row]) -> Mapping[str, str]:
    return {str(row['test_id']): str(row['owner_task_id']) for row in rows}


def read_open_owners(project_root: Path) -> Mapping[str, str]:
    """Each open flake debt's owner task, by test id; none when the ledger never wrote."""
    empty: Mapping[str, str] = {}
    query = RunsQuery(
        sql='SELECT test_id, owner_task_id FROM flake_debt WHERE resolved_at IS NULL AND owner_task_id IS NOT NULL',
        params=(), decode=_decode_owners,
        requires_columns={'flake_debt': frozenset(('test_id', 'owner_task_id', 'resolved_at'))},
        fallback=_when_absent('flake_debt', empty),
    )
    found = _read_runs(project_root, 'flake_debt', query)
    return empty if found is None else found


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


def _candidate_nodeids(test_id: str, modules: Sequence[str]) -> tuple[str, ...]:
    """The repo-rooted node ids *test_id* can name, before the checkout is asked; no I/O.

    A replay id or a module-qualified ledger id (``<module>::<path>::<node>``, a PytestNode) names its two
    PytestNode.repo_nodeids. A module-relative ledger id (``<path>::<node>``, *path* ending ``.py``) names itself
    under every module prefix in *modules*, and itself rooted at the tree. Any other id names nothing.
    """
    node = parse_node(test_id)
    if isinstance(node, PytestNode):
        return node.repo_nodeids
    path, separator, rest = test_id.partition(NODE_SEPARATOR)
    if node is not None or not separator or not rest or not path.endswith('.py'):
        return ()
    return (*(f'{prefix}/{test_id}' for prefix in modules), test_id)


def _normalised(nodeid: str) -> str | None:
    """*nodeid* with its file part normalised, so ``./x.py`` and ``x.py`` are one node; None for a file part
    that leaves the tree."""
    path, separator, rest = nodeid.partition(NODE_SEPARATOR)
    path = posixpath.normpath(path)
    if path.startswith(('/', '../')) or path == '..':
        return None
    return f'{path}{separator}{rest}'


def read_checkout_nodeids(
    project_root: Path, modules: Sequence[str], test_ids: Iterable[str],
) -> Mapping[str, frozenset[str]]:
    """For each of *test_ids*, the repo-rooted node ids it can name whose file exists under *project_root*.

    An id naming exactly one node names one file in the checkout; an id naming none or several cannot be
    placed, which the subset-failures mark reads as owning nothing (readout.py::subset_failures).
    """
    found: dict[str, frozenset[str]] = {}
    for test_id in test_ids:
        nodeids = (_normalised(nodeid) for nodeid in _candidate_nodeids(test_id, modules))
        found[test_id] = frozenset(
            nodeid for nodeid in nodeids
            if nodeid is not None and (project_root / nodeid.partition(NODE_SEPARATOR)[0]).is_file()
        )
    return found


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
    #: For every replay failing id and every open debt id, the repo-rooted node ids it names in the checkout.
    checkout_nodeids: Mapping[str, frozenset[str]]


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


@dataclass(frozen=True)
class _RunsMarks:
    """What the marks read from runs.db, read before any event loop runs (INV-8)."""

    blocks: tuple[ScheduleBlock, ...]
    landings: tuple[Landing, ...]
    breaches: tuple[BreachEvent, ...]
    open_owners: Mapping[str, str]


def _read_runs_marks(project_root: Path, window: ReadWindow) -> _RunsMarks:
    return _RunsMarks(
        blocks=schedule_blocks(read_events(project_root, EventType.merge_verify, window)),
        landings=landings(read_events(project_root, EventType.merge_finalized, window)),
        breaches=breach_events(read_events(project_root, EventType.merge_schedule_bound_breach, window)),
        open_owners=read_open_owners(project_root),
    )


async def _read_marks(
    project_root: Path, schedule: MergeTestScheduleConfig, modules: tuple[str, ...], window: ReadWindow,
    runs: _RunsMarks,
) -> MarkEvidence:
    store = ScheduleStore(schedule_db_path(project_root))
    fit_ids = {block.fit_id for block in runs.blocks if block.fit_id is not None}
    fits = _checked(await read_model_fits(store, fit_ids), 'model fits')
    try:
        rows = await read_would_leaks(store)
    except (sqlite3.Error, ValueError, TypeError) as exc:
        raise ReadoutReadError(f'{store.path}: would_leak: {exc!r}') from exc
    moves = _checked(await read_newest_moves(store, MOVE_CAP), 'main moves')
    replays = read_replays(project_root, window)
    failing = {test_id for record in replays for test_id in record.failing}
    checkout = read_checkout_nodeids(project_root, modules, sorted(failing | set(runs.open_owners)))
    return MarkEvidence(
        window=window,
        schedule=schedule,
        blocks=runs.blocks,
        fits=fits,
        landings=runs.landings,
        would_leaks=tuple(row for row in rows if row.observed_at is not None and window.holds(row.observed_at)),
        untimed_would_leaks=sum(1 for row in rows if row.observed_at is None),
        moves=_window_moves(moves, window, MOVE_CAP),
        breaches=runs.breaches,
        replays=replays,
        replay_owners=read_replay_owners(project_root, window.end),
        open_owners=runs.open_owners,
        checkout_nodeids=checkout,
    )


def _module_prefixes(config: OrchestratorConfig) -> tuple[str, ...]:
    """Every configured module's prefix: a superset of the merge set, so an id can only gain candidates, and more
    candidates can only fail the subset-failures mark closed."""
    return tuple(sorted(module.prefix for module in config.module_configs_or_empty.values()))


def read_mark_evidence(project_root: Path, config: OrchestratorConfig, window: ReadWindow) -> MarkEvidence:
    """The marks' evidence; synchronous, so call it with no running event loop.

    The module prefixes come from *config*, which must resolve its project_root to *project_root*.
    """
    _require_configured_root(project_root, config)
    runs = _read_runs_marks(project_root, window)
    return asyncio.run(
        _read_marks(project_root, config.merge_test_schedule, _module_prefixes(config), window, runs),
    )


def _newest_fit(result: ModelFit | ScheduleUnavailable) -> ModelFit | None:
    if isinstance(result, ScheduleUnavailable) and result.reason is ScheduleUnavailableReason.NO_MODEL_FIT:
        return None
    return _checked(result, 'newest model fit')


async def _read_readout(
    project_root: Path, schedule: MergeTestScheduleConfig, modules: tuple[str, ...], window: ReadWindow,
    runs: _RunsMarks, controls: ControlRuns,
) -> ReadoutEvidence:
    marks = await _read_marks(project_root, schedule, modules, window, runs)
    store = ScheduleStore(schedule_db_path(project_root))
    return ReadoutEvidence(
        marks=marks,
        leaks=_checked(await read_leaks(store), 'leaks'),
        mode_state=_checked(await read_mode_state(store), 'mode state'),
        newest_fit=_newest_fit(await read_model_fit(store)),
        outcome_runs=read_outcome_runs(project_root, window),
        controls=controls,
    )


def _require_configured_root(project_root: Path, config: OrchestratorConfig) -> None:
    """The marks and D14 read the checkout, git and the stores under *project_root* but the module set from the
    config, which resolves its modules against config.project_root (ORCH_PROJECT_ROOT outranks the yaml); the
    two must be one root."""
    configured, given = Path(config.project_root).resolve(), project_root.resolve()
    if configured != given:
        raise ReadoutReadError(
            f'the config resolves project_root to {configured} (ORCH_PROJECT_ROOT or its project_root key), not '
            f'the readout\'s {given}; the marks and D14 would resolve ids against another project\'s modules',
        )


def read_readout_evidence(project_root: Path, config: OrchestratorConfig, window: ReadWindow) -> ReadoutEvidence:
    """Every section's evidence; synchronous, so call it with no running event loop.

    D14's lists plan main's head in git, which the marks' evidence never does. *config* must resolve its
    project_root to *project_root*, or the read is refused.
    """
    _require_configured_root(project_root, config)
    schedule = config.merge_test_schedule
    runs = _read_runs_marks(project_root, window)
    controls = control_runs(read_untyped_events(project_root, CONTROL_RUN_EVENT, window))
    evidence = asyncio.run(_read_readout(project_root, schedule, _module_prefixes(config), window, runs, controls))
    if evidence.newest_fit is None:
        return evidence
    flake_rows = read_flake_rows(project_root, window.end - timedelta(days=schedule.older_red_days))
    lists = negative_value_lists(
        project_root, config, evidence.newest_fit, flake_rows, evidence.marks.open_owners, window.end,
    )
    return dataclasses.replace(evidence, negative_value=lists)
