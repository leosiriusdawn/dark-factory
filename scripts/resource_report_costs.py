"""The ``costs`` report: what verify runs and agent attempts cost, per project, role and host.

PRD ``plans/per-consumer-resource-recording-prd.md`` leaf 8. Each named project
root's runs.db is opened read-only. The project is that root, never a field of
the rows it holds. The report is rendered as text and JSON by
scripts/resource_report_costs_render.py.

Each source is read in one of three states. ``no_producer``: its producer has
never written to this runs.db, so it has no figures rather than zero ones.
``quiet``: it has written, but nothing since the report's start. ``rows``: what
it wrote since then. The event type comes from ``shared.run_events`` and the
attempt reading columns from ``shared.cgroup_placement``; neither is spelled here.

Every agent attempt counts, returned or discarded: each ran in its own cgroup
and was spent (the summing readers' rule in shared/src/shared/invocation_attempts.py).
"""
from __future__ import annotations

import json
import sqlite3
from collections import Counter
from collections.abc import Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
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

_VERIFY_EVENT = EventType.verify_command_resources.value
_RESOURCE_NAMES: tuple[str, ...] = tuple(name for name, _ in RESOURCE_COLUMNS)


def _resource_column(name: str) -> str:
    if name not in _RESOURCE_NAMES:
        raise ImportError(f'{name!r} is not an attempt reading column of shared.cgroup_placement: {_RESOURCE_NAMES}')
    return name


_CAPTURE = _resource_column('cgroup_capture')


def _read_only(path: Path) -> sqlite3.Connection:
    return sqlite3.connect(f'{path.absolute().as_uri()}?mode=ro', uri=True)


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


@dataclass(frozen=True)
class SourceRead(Generic[CostKey]):
    """One source of one runs.db over the report's window.

    ``detail`` says why there is no producer. ``latest`` is the newest row the
    producer ever wrote. ``skipped`` counts the rows in the window that did not
    decode, and ``unplaced`` the agent attempts in it no placement read.
    """

    state: SourceState
    detail: str | None
    latest: datetime | None
    skipped: int = 0
    unplaced: int = 0
    rows: tuple[CostRow[CostKey], ...] = ()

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
    return frozenset(name for (name,) in conn.execute("SELECT name FROM sqlite_master WHERE type = 'table'"))


def _verify_reading(row: tuple[object]) -> Reading[VerifyKey]:
    """The reading one verify event's C4 record carries; ValueError or TypeError when it does not decode."""
    (data,) = row
    payload = json.loads(data) if isinstance(data, str) else None
    record = payload.get('record') if isinstance(payload, dict) else None
    if not isinstance(record, dict):
        raise ValueError(f'not a verify event payload carrying a record: {data!r}')
    resources = CommandResources.from_dict(record)
    return Reading(
        VerifyKey(resources.role, resources.leg, resources.host),
        resources.capture, resources.cpu_usec, resources.memory_peak_bytes,
    )


def _read_verify(conn: sqlite3.Connection, tables: frozenset[str], bound: str) -> SourceRead[VerifyKey]:
    if 'events' not in tables:
        return SourceRead(SourceState.NO_PRODUCER, 'runs.db has no events table', None)
    (latest,) = conn.execute(
        'SELECT MAX(timestamp) FROM events WHERE event_type = ?', (_VERIFY_EVENT,)
    ).fetchone()
    if latest is None:
        return SourceRead(
            SourceState.NO_PRODUCER, 'no verify run has been recorded in this runs.db', None
        )
    window = conn.execute(
        'SELECT data FROM events WHERE event_type = ? AND timestamp >= ?', (_VERIFY_EVENT, bound)
    )
    readings, skipped = _decoded(window, _verify_reading)
    return _produced(latest, readings, skipped=skipped)


_ATTEMPTS_SQL = f'SELECT role, model, {", ".join(_RESOURCE_NAMES)} FROM invocations WHERE completed_at >= ?'


def _agent_reading(row: sqlite3.Row) -> Reading[AgentKey]:
    """The reading one attempt's columns carry, rebuilt so AttemptResources' invariant runs again."""
    fields = {name: row[name] for name in _RESOURCE_NAMES}
    resources = AttemptResources(**{**fields, _CAPTURE: CgroupCapture(fields[_CAPTURE])})
    return Reading(
        AgentKey(row['role'], row['model']),
        resources.cgroup_capture, resources.cpu_usec, resources.memory_peak_bytes,
    )


def _read_agents(conn: sqlite3.Connection, tables: frozenset[str], bound: str) -> SourceRead[AgentKey]:
    if 'invocations' not in tables:
        return SourceRead(SourceState.NO_PRODUCER, 'runs.db has no invocations table', None)
    columns = {name for (name,) in conn.execute("SELECT name FROM pragma_table_info('invocations')")}
    if not columns.issuperset(_RESOURCE_NAMES):
        return SourceRead(
            SourceState.NO_PRODUCER, 'the invocations table predates the cgroup reading columns', None
        )
    (latest,) = conn.execute(
        f'SELECT MAX(completed_at) FROM invocations WHERE {_CAPTURE} IS NOT NULL'
    ).fetchone()
    cursor = conn.cursor()
    cursor.row_factory = sqlite3.Row
    window = cursor.execute(_ATTEMPTS_SQL, (bound,)).fetchall()
    placed = [row for row in window if row[_CAPTURE] is not None]
    unplaced = len(window) - len(placed)
    if latest is None:
        return SourceRead(
            SourceState.NO_PRODUCER, 'no attempt carries a cgroup reading', None, unplaced=unplaced
        )
    readings, skipped = _decoded(placed, _agent_reading)
    return _produced(latest, readings, skipped=skipped, unplaced=unplaced)


def _read_root(root: Path, since: datetime) -> RootCosts:
    path = runs_db(root)
    if not path.is_file():
        return RootCosts(root, path, RootStatus.MISSING, None)
    bound = since.astimezone(UTC).isoformat()
    try:
        conn = _read_only(path)
        try:
            tables = _tables(conn)
            verify = _read_verify(conn, tables, bound)
            agents = _read_agents(conn, tables, bound)
        finally:
            conn.close()
    except sqlite3.Error as exc:
        return RootCosts(root, path, RootStatus.UNREADABLE, f'{type(exc).__name__}: {exc}')
    return RootCosts(root, path, RootStatus.READ, None, verify, agents)


def read_costs_report(roots: Sequence[Path], *, since: datetime) -> CostsReport:
    """What each of *roots* recorded at or after *since*, the roots in the order given."""
    return CostsReport(tuple(_read_root(root, since) for root in roots), since)
