"""The ``costs`` report: what verify runs and agent attempts cost, per project, role and host.

PRD ``plans/per-consumer-resource-recording-prd.md`` leaf 8. Each named project
root's runs.db is opened read-only. The project is that root, never a field of
the rows it holds. The report is rendered as text and JSON by
scripts/resource_report_costs_render.py.

Each source is read in one of four states. ``no_producer``: its producer has
never written to this runs.db, so it has no figures rather than zero ones.
``quiet``: it has written, but nothing since the report's start. ``rows``: what
it wrote since then. ``unreadable``: that source's read failed, which leaves
the other source's read standing. The event type comes from
``shared.run_events`` and the attempt reading columns from
``shared.cgroup_placement.RESOURCE_COLUMNS``; the one column named here,
cgroup_capture, is checked against it at import.

The store is opened, its window bounds spelled and its events read through
the C5 read model (shared/src/shared/runs_read/), so a change to the
producers' timestamp spelling or the events row decoder has one home there.

Every agent attempt counts, returned or discarded: each ran in its own cgroup
and was spent (the summing readers' rule in shared/src/shared/invocation_attempts.py).
"""
from __future__ import annotations

import sqlite3
from collections import Counter
from collections.abc import Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime
from enum import StrEnum
from pathlib import Path
from types import MappingProxyType
from typing import Generic, NamedTuple, TypeVar

import _checkout as _checkout
from _report_stats import nearest_rank_percentile, parse_instant
from orchestrator.verify_command_resources import Capture, CommandResources
from resource_report_holds import RootStatus
from shared.cgroup_placement import RESOURCE_COLUMNS, AttemptResources, CgroupCapture
from shared.project_layout import runs_db
from shared.run_events import EventType
from shared.runs_read.events import decode_event_row, events_of_types
from shared.runs_read.query import RunsQuery, SchemaTooOld, producer_timestamp, run_query
from shared.tasks_db_readonly import TABLE_NAMES_SQL, connect_readonly

__all__ = [
    'AgentKey',
    'CostKey',
    'CostRow',
    'CostsReport',
    'Distribution',
    'Reading',
    'RootCosts',
    'SourceRead',
    'SourceState',
    'VerifyKey',
    'cost_rows',
    'read_costs_report',
]

_VERIFY_EVENT = EventType.verify_command_resources
_RESOURCE_NAMES: tuple[str, ...] = tuple(name for name, _ in RESOURCE_COLUMNS)


def _resource_column(name: str) -> str:
    if name not in _RESOURCE_NAMES:
        raise ImportError(f'{name!r} is not an attempt reading column of shared.cgroup_placement: {_RESOURCE_NAMES}')
    return name


_CAPTURE = _resource_column('cgroup_capture')


class VerifyKey(NamedTuple):
    """A verify run's group, from its C4 record; any field the record lacks is None."""

    role: str | None
    leg: str | None
    host: str | None


class AgentKey(NamedTuple):
    """An agent attempt's group: its role and its routing model alias."""

    role: str | None
    model: str | None


CostKey = TypeVar('CostKey', VerifyKey, AgentKey)
_Figure = TypeVar('_Figure', int, float)
_Row = TypeVar('_Row')


@dataclass(frozen=True)
class Reading(Generic[CostKey]):
    """One run's measured cost; a figure the producer did not measure is None, never 0."""

    key: CostKey
    capture: Capture | CgroupCapture
    cpu_usec: int | None
    memory_peak_bytes: int | None


@dataclass(frozen=True)
class Distribution(Generic[_Figure]):
    """Nearest-rank percentiles over the readings that carry the figure; None when none do."""

    p50: _Figure | None
    p90: _Figure | None
    max: _Figure | None


@dataclass(frozen=True)
class CostRow(Generic[CostKey]):
    key: CostKey
    runs: int
    captures: Mapping[str, int]
    cpu_seconds_total: float | None
    cpu_seconds: Distribution[float]
    memory_peak_bytes: Distribution[int]


_USEC_PER_SECOND = 1_000_000
_PERCENTILES = (50, 90, 100)


def _distribution(values: Sequence[_Figure]) -> Distribution[_Figure]:
    p50, p90, top = (nearest_rank_percentile(values, pct) for pct in _PERCENTILES)
    return Distribution(p50, p90, top)


def _total(values: Iterable[float | None]) -> float | None:
    present = [value for value in values if value is not None]
    return sum(present) if present else None


def _cost_row(key: CostKey, readings: Sequence[Reading[CostKey]]) -> CostRow[CostKey]:
    cpu = [r.cpu_usec / _USEC_PER_SECOND for r in readings if r.cpu_usec is not None]
    peaks = [r.memory_peak_bytes for r in readings if r.memory_peak_bytes is not None]
    captures = Counter(str(r.capture) for r in readings)
    return CostRow(
        key, len(readings), MappingProxyType(dict(sorted(captures.items()))),
        _total(cpu), _distribution(cpu), _distribution(peaks),
    )


def _none_first(key: tuple[str | None, ...]) -> tuple[tuple[bool, str], ...]:
    return tuple((value is not None, value or '') for value in key)


def cost_rows(readings: Iterable[Reading[CostKey]]) -> tuple[CostRow[CostKey], ...]:
    """One row per key, sorted by key with a missing field first."""
    groups: dict[CostKey, list[Reading[CostKey]]] = {}
    for reading in readings:
        groups.setdefault(reading.key, []).append(reading)
    return tuple(_cost_row(key, groups[key]) for key in sorted(groups, key=_none_first))


class SourceState(StrEnum):
    ROWS = 'rows'
    QUIET = 'quiet'
    NO_PRODUCER = 'no_producer'
    UNREADABLE = 'unreadable'


_EXPLAINED_STATES = frozenset({SourceState.NO_PRODUCER, SourceState.UNREADABLE})


@dataclass(frozen=True)
class SourceRead(Generic[CostKey]):
    """One source of one runs.db over the report's window.

    ``detail`` says why there is no producer, or why the read failed, and is
    None in every other state. ``latest`` is the newest row the producer ever
    wrote. ``skipped`` counts the rows in the window that did not decode, and
    ``unplaced`` the agent attempts in it no placement read. Only ``rows``
    holds window rows, skipped ones included.
    """

    state: SourceState
    detail: str | None
    latest: datetime | None
    skipped: int = 0
    unplaced: int = 0
    rows: tuple[CostRow[CostKey], ...] = ()

    def __post_init__(self) -> None:
        if self.state in _EXPLAINED_STATES:
            if not self.detail:
                raise ValueError(f'a {self.state} source must say why in detail, got {self.detail!r}')
        elif self.detail is not None:
            raise ValueError(f'a {self.state} source carries no detail, got {self.detail!r}')
        if self.state is not SourceState.ROWS and (self.rows or self.skipped):
            raise ValueError(
                f'a {self.state} source holds no window rows, '
                f'got {len(self.rows)} rows and {self.skipped} skipped'
            )

    @property
    def runs(self) -> int:
        return sum(row.runs for row in self.rows)

    @property
    def cpu_seconds_total(self) -> float | None:
        return _total(row.cpu_seconds_total for row in self.rows)


@dataclass(frozen=True)
class RootCosts:
    """One root's runs.db, whether it was read, and each source's read when it was."""

    root: Path
    runs_db: Path
    status: RootStatus
    detail: str | None
    verify: SourceRead[VerifyKey] | None = None
    agents: SourceRead[AgentKey] | None = None


@dataclass(frozen=True)
class CostsReport:
    roots: tuple[RootCosts, ...]
    since: datetime


def _decoded(
    rows: Iterable[_Row], decode: Callable[[_Row], Reading[CostKey]]
) -> tuple[list[Reading[CostKey]], int]:
    """Each row *decode* reads, and how many it refused with ValueError or TypeError."""
    readings: list[Reading[CostKey]] = []
    skipped = 0
    for row in rows:
        try:
            readings.append(decode(row))
        except (ValueError, TypeError):
            skipped += 1
    return readings, skipped


def _produced(
    latest: object, readings: Sequence[Reading[CostKey]], *, skipped: int, unplaced: int = 0
) -> SourceRead[CostKey]:
    state = SourceState.ROWS if readings or skipped else SourceState.QUIET
    return SourceRead(state, None, parse_instant(latest), skipped, unplaced, cost_rows(readings))


def _tables(conn: sqlite3.Connection) -> frozenset[str]:
    return frozenset(name for (name,) in conn.execute(TABLE_NAMES_SQL))


def _error_detail(exc: Exception) -> str:
    return f'{type(exc).__name__}: {exc}'


def _rows(rows: Sequence[sqlite3.Row]) -> list[sqlite3.Row]:
    """The fetched rows as they are, so each is decoded, and counted when it fails, on its own."""
    return list(rows)


def _latest(rows: Sequence[sqlite3.Row]) -> object:
    return rows[0]['latest'] if rows else None


_LATEST_VERIFY = RunsQuery(
    'SELECT MAX(timestamp) AS latest FROM events WHERE event_type = ?', (_VERIFY_EVENT.value,),
    decode=_latest,
)


def _verify_window(since: datetime) -> RunsQuery[list[sqlite3.Row]]:
    """events_of_types' statement for verify events since *since*, its rows left undecoded.

    The shared decode would refuse the whole window for one malformed row;
    this report counts that row as skipped and reads the rest.
    """
    statement = events_of_types([_VERIFY_EVENT], since=since)
    return RunsQuery(statement.sql, statement.params, decode=_rows)


def _verify_reading(row: sqlite3.Row) -> Reading[VerifyKey]:
    """The reading one verify event's C4 record carries; ValueError or TypeError when it does not decode."""
    record = decode_event_row(row).data.get('record')
    if not isinstance(record, Mapping):
        raise ValueError(f'events row {row["id"]}: not a verify event payload carrying a record')
    resources = CommandResources.from_dict(record)
    return Reading(
        VerifyKey(resources.role, resources.leg, resources.host),
        resources.capture, resources.cpu_usec, resources.memory_peak_bytes,
    )


def _read_verify(conn: sqlite3.Connection, tables: frozenset[str], since: datetime) -> SourceRead[VerifyKey]:
    if 'events' not in tables:
        return SourceRead(SourceState.NO_PRODUCER, 'runs.db has no events table', None)
    latest = run_query(conn, _LATEST_VERIFY)
    if latest is None:
        return SourceRead(
            SourceState.NO_PRODUCER, 'no verify run has been recorded in this runs.db', None
        )
    readings, skipped = _decoded(run_query(conn, _verify_window(since)), _verify_reading)
    return _produced(latest, readings, skipped=skipped)


_READING_COLUMNS = {'invocations': frozenset(_RESOURCE_NAMES)}
_LATEST_PLACED = RunsQuery(
    f'SELECT MAX(completed_at) AS latest FROM invocations WHERE {_CAPTURE} IS NOT NULL', (),
    decode=_latest, requires_columns=_READING_COLUMNS,
)
_ATTEMPTS_SQL = f'SELECT role, model, {", ".join(_RESOURCE_NAMES)} FROM invocations WHERE completed_at >= ?'


def _attempts_window(since: datetime) -> RunsQuery[list[sqlite3.Row]]:
    return RunsQuery(
        _ATTEMPTS_SQL, (producer_timestamp(since),), decode=_rows, requires_columns=_READING_COLUMNS
    )


def _agent_reading(row: sqlite3.Row) -> Reading[AgentKey]:
    """The reading one attempt's columns carry, rebuilt so AttemptResources' invariant runs again."""
    fields = {name: row[name] for name in _RESOURCE_NAMES}
    resources = AttemptResources(**{**fields, _CAPTURE: CgroupCapture(fields[_CAPTURE])})
    return Reading(
        AgentKey(row['role'], row['model']),
        resources.cgroup_capture, resources.cpu_usec, resources.memory_peak_bytes,
    )


def _read_agents(conn: sqlite3.Connection, tables: frozenset[str], since: datetime) -> SourceRead[AgentKey]:
    if 'invocations' not in tables:
        return SourceRead(SourceState.NO_PRODUCER, 'runs.db has no invocations table', None)
    try:
        latest = run_query(conn, _LATEST_PLACED)
        window = run_query(conn, _attempts_window(since))
    except SchemaTooOld:
        return SourceRead(
            SourceState.NO_PRODUCER, 'the invocations table predates the cgroup reading columns', None
        )
    placed = [row for row in window if row[_CAPTURE] is not None]
    unplaced = len(window) - len(placed)
    if latest is None:
        return SourceRead(
            SourceState.NO_PRODUCER, 'no attempt carries a cgroup reading', None, unplaced=unplaced
        )
    readings, skipped = _decoded(placed, _agent_reading)
    return _produced(latest, readings, skipped=skipped, unplaced=unplaced)


def _guarded(
    read: Callable[[sqlite3.Connection, frozenset[str], datetime], SourceRead[CostKey]],
    conn: sqlite3.Connection, tables: frozenset[str], since: datetime,
) -> SourceRead[CostKey]:
    """*read* of one source, or that source unreadable when sqlite fails it."""
    try:
        return read(conn, tables, since)
    except sqlite3.Error as exc:
        return SourceRead(SourceState.UNREADABLE, _error_detail(exc), None)


def _read_root(root: Path, since: datetime) -> RootCosts:
    path = runs_db(root)
    if not path.is_file():
        return RootCosts(root, path, RootStatus.MISSING, None)
    try:
        conn = connect_readonly(path)
        try:
            tables = _tables(conn)
            verify = _guarded(_read_verify, conn, tables, since)
            agents = _guarded(_read_agents, conn, tables, since)
        finally:
            conn.close()
    except sqlite3.Error as exc:
        return RootCosts(root, path, RootStatus.UNREADABLE, _error_detail(exc))
    return RootCosts(root, path, RootStatus.READ, None, verify, agents)


def read_costs_report(roots: Sequence[Path], *, since: datetime) -> CostsReport:
    """What each of *roots* recorded at or after *since*, the roots in the order given."""
    return CostsReport(tuple(_read_root(root, since) for root in roots), since)
