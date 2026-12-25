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
"""
from __future__ import annotations

import sqlite3
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from enum import StrEnum
from pathlib import Path

import _checkout as _checkout
from _report_stats import parse_instant
from resource_report_holds import RootStatus
from shared.cgroup_placement import RESOURCE_COLUMNS
from shared.project_layout import runs_db
from shared.run_events import EventType

__all__ = ['CostsReport', 'RootCosts', 'SourceRead', 'SourceState', 'read_costs_report']

_VERIFY_EVENT = EventType.verify_command_resources.value
_RESOURCE_NAMES: tuple[str, ...] = tuple(name for name, _ in RESOURCE_COLUMNS)


def _resource_column(name: str) -> str:
    if name not in _RESOURCE_NAMES:
        raise ImportError(f'{name!r} is not an attempt reading column of shared.cgroup_placement: {_RESOURCE_NAMES}')
    return name


_CAPTURE = _resource_column('cgroup_capture')


def _read_only(path: Path) -> sqlite3.Connection:
    return sqlite3.connect(f'{path.absolute().as_uri()}?mode=ro', uri=True)


class SourceState(StrEnum):
    ROWS = 'rows'
    QUIET = 'quiet'
    NO_PRODUCER = 'no_producer'


@dataclass(frozen=True)
class SourceRead:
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
    rows: tuple[()] = ()


@dataclass(frozen=True)
class RootCosts:
    """One root's runs.db, whether it was read, and each source's read when it was."""

    root: Path
    runs_db: Path
    status: RootStatus
    detail: str | None
    verify: SourceRead | None = None
    agents: SourceRead | None = None


@dataclass(frozen=True)
class CostsReport:
    roots: tuple[RootCosts, ...]
    since: datetime


def _unproduced(detail: str, *, unplaced: int = 0) -> SourceRead:
    return SourceRead(SourceState.NO_PRODUCER, detail, None, unplaced=unplaced)


def _produced(latest: object, window_rows: int, *, unplaced: int = 0) -> SourceRead:
    state = SourceState.ROWS if window_rows else SourceState.QUIET
    return SourceRead(state, None, parse_instant(latest), unplaced=unplaced)


def _tables(conn: sqlite3.Connection) -> frozenset[str]:
    return frozenset(name for (name,) in conn.execute("SELECT name FROM sqlite_master WHERE type = 'table'"))


def _read_verify(conn: sqlite3.Connection, tables: frozenset[str], bound: str) -> SourceRead:
    if 'events' not in tables:
        return _unproduced('runs.db has no events table')
    (latest,) = conn.execute(
        'SELECT MAX(timestamp) FROM events WHERE event_type = ?', (_VERIFY_EVENT,)
    ).fetchone()
    if latest is None:
        return _unproduced('no verify run has been recorded in this runs.db')
    window = conn.execute(
        'SELECT data FROM events WHERE event_type = ? AND timestamp >= ?', (_VERIFY_EVENT, bound)
    ).fetchall()
    return _produced(latest, len(window))


def _read_agents(conn: sqlite3.Connection, tables: frozenset[str], bound: str) -> SourceRead:
    if 'invocations' not in tables:
        return _unproduced('runs.db has no invocations table')
    columns = {name for (name,) in conn.execute("SELECT name FROM pragma_table_info('invocations')")}
    if not columns.issuperset(_RESOURCE_NAMES):
        return _unproduced('the invocations table predates the cgroup reading columns')
    (unplaced,) = conn.execute(
        f'SELECT COUNT(*) FROM invocations WHERE completed_at >= ? AND {_CAPTURE} IS NULL', (bound,)
    ).fetchone()
    (latest,) = conn.execute(
        f'SELECT MAX(completed_at) FROM invocations WHERE {_CAPTURE} IS NOT NULL'
    ).fetchone()
    if latest is None:
        return _unproduced('no attempt carries a cgroup reading', unplaced=unplaced)
    (window_rows,) = conn.execute(
        f'SELECT COUNT(*) FROM invocations WHERE completed_at >= ? AND {_CAPTURE} IS NOT NULL', (bound,)
    ).fetchone()
    return _produced(latest, window_rows, unplaced=unplaced)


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
