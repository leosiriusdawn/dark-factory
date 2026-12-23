"""A project's task activity, read from its runs.db: who started lately, who finished, since when."""

from __future__ import annotations

import sqlite3
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager, closing
from datetime import UTC, datetime, timedelta
from pathlib import Path

import aiosqlite
import pytest
from _project_runs_db import drop_tables, write_project_runs_db
from shared.project_layout import runs_db

import dashboard.data.task_activity as task_activity
from dashboard.data.datum import DatumState
from dashboard.data.prd_view import MOVING_WINDOW_DAYS
from dashboard.data.task_activity import acquire_activity, clear_activity_state
from dashboard.data.ttl_cache import CachePolicy, CacheRegistry, install_caches

NOW = datetime(2026, 11, 5, 9, 0, tzinfo=UTC)


def ago(days: float) -> datetime:
    return NOW - timedelta(days=days)


EVENTS = [
    (ago(50), '1', 'phase_enter', {}),
    (ago(13), '1', 'task_started', {}),
    (ago(15), '2', 'task_started', {}),
    (ago(10), '3', 'task_started', {}),
    (ago(2), '3', 'task_started', {}),
    (ago(1), 'abc', 'task_started', {}),
    (ago(3), '4', 'task_completed', {'outcome': 'done'}),
    (ago(2), '5', 'task_completed', {'outcome': 'done'}),
    (ago(2), '6', 'task_completed', {'outcome': 'blocked'}),
    (ago(2), '7', 'task_completed', 'not json'),
    (ago(40), '9', 'task_completed', {'outcome': 'done'}),
    (ago(1), 'abc', 'task_completed', {'outcome': 'done'}),
]
TASK_RESULTS = [
    ('4', 'done', ago(1)),
    ('5', 'done', ago(5)),
    ('8', 'blocked', ago(1)),
    ('10', 'done', None),
]


@pytest.fixture(autouse=True)
def _forget_activity():
    clear_activity_state()
    yield
    clear_activity_state()


@asynccontextmanager
async def opened(store: Path) -> AsyncIterator[aiosqlite.Connection]:
    """The store as the dashboard's DbPool opens it: read-only, rows by name."""
    async with aiosqlite.connect(f'{store.as_uri()}?mode=ro', uri=True) as conn:
        conn.row_factory = aiosqlite.Row
        yield conn


def without_column(store: Path, table: str, column: str) -> Path:
    """Rebuild *table* in *store* without *column*: a store its producer wrote before adding it."""
    with closing(sqlite3.connect(store)) as conn:
        kept = [row[1] for row in conn.execute(f'PRAGMA table_info({table})') if row[1] != column]
        conn.execute(f'CREATE TABLE {table}_rebuilt AS SELECT {", ".join(kept)} FROM {table}')
        conn.execute(f'DROP TABLE {table}')
        conn.execute(f'ALTER TABLE {table}_rebuilt RENAME TO {table}')
        conn.commit()
    return store


async def activity_of(
    root: Path, *, without_task_results: bool = False, without_completed_at: bool = False,
    without_events: bool = False, **written,
):
    store = write_project_runs_db(root, **written)
    if without_task_results:
        drop_tables(store, 'task_results')
    if without_completed_at:
        without_column(store, 'task_results', 'completed_at')
    if without_events:
        drop_tables(store, 'events')
    async with opened(store) as conn:
        return await acquire_activity(conn, root, now=NOW)


async def test_started_holds_each_tasks_latest_start_inside_the_moving_window(tmp_path):
    datum = await activity_of(tmp_path, events=EVENTS, task_results=TASK_RESULTS)

    assert MOVING_WINDOW_DAYS == 14
    assert datum.state is DatumState.FRESH
    assert datum.as_of == NOW
    assert datum.value is not None
    assert dict(datum.value.started) == {1: ago(13), 3: ago(2)}


async def test_completed_holds_each_tasks_latest_done_completion_from_events_or_results(tmp_path):
    datum = await activity_of(tmp_path, events=EVENTS, task_results=TASK_RESULTS)

    assert datum.value is not None
    assert dict(datum.value.completed) == {4: ago(1), 5: ago(2), 9: ago(40)}


async def test_every_started_task_and_the_first_event_are_known(tmp_path):
    datum = await activity_of(tmp_path, events=EVENTS, task_results=TASK_RESULTS)

    assert datum.value is not None
    assert datum.value.ever_started == frozenset({1, 2, 3})
    assert datum.value.first_event_at == ago(50)


async def test_an_empty_runs_db_has_no_first_event(tmp_path):
    datum = await activity_of(tmp_path)

    assert datum.state is DatumState.FRESH
    assert datum.value is not None
    assert datum.value.first_event_at is None
    assert datum.value.ever_started == frozenset()


async def test_no_runs_db_is_unknown_naming_where_it_was_looked_for(tmp_path):
    datum = await acquire_activity(None, tmp_path, now=NOW)

    assert datum.state is DatumState.UNKNOWN
    assert datum.value is None
    assert str(runs_db(tmp_path)) in (datum.reason or '')


WALK_TIMED_OUT = 'the request walk of run ledgers did not finish within 2.0s'


async def test_no_connection_for_a_known_reason_is_unknown_with_that_reason(tmp_path):
    datum = await acquire_activity(None, tmp_path, now=NOW, absent_reason=WALK_TIMED_OUT)

    assert datum.state is DatumState.UNKNOWN
    assert datum.reason == WALK_TIMED_OUT


async def test_no_connection_after_a_good_read_serves_the_last_good_activity(
    tmp_path, fake_clock,
):
    ttl = 60.0
    install_caches(CacheRegistry.build(
        {'task_activity': CachePolicy(ttl_seconds=ttl, clock=fake_clock)},
    ))
    good = await activity_of(tmp_path, events=EVENTS, task_results=TASK_RESULTS)
    fake_clock.advance(ttl)

    datum = await acquire_activity(
        None, tmp_path, now=NOW + timedelta(seconds=1), absent_reason=WALK_TIMED_OUT,
    )

    assert datum.state is DatumState.STALE
    assert datum.reason == WALK_TIMED_OUT
    assert datum.value == good.value
    assert datum.as_of == NOW


async def test_a_runs_db_without_task_results_is_a_lower_bound_naming_the_table(tmp_path):
    datum = await activity_of(tmp_path, events=EVENTS, without_task_results=True)

    assert datum.state is DatumState.LOWER_BOUND
    assert 'task_results' in (datum.reason or '')
    assert datum.value is not None
    assert dict(datum.value.completed) == {4: ago(3), 5: ago(2), 9: ago(40)}


async def test_a_task_results_table_without_completed_at_is_a_lower_bound_from_events(tmp_path):
    """The read model's fallback reads such a store's completions from events, not as unreadable."""
    datum = await activity_of(
        tmp_path, events=EVENTS, task_results=TASK_RESULTS, without_completed_at=True,
    )

    assert datum.state is DatumState.LOWER_BOUND, datum.reason
    assert 'task_results' in (datum.reason or '')
    assert datum.value is not None
    assert dict(datum.value.completed) == {4: ago(3), 5: ago(2), 9: ago(40)}
    assert dict(datum.value.started) == {1: ago(13), 3: ago(2)}


async def test_a_store_that_cannot_be_read_is_unknown_naming_its_runs_db(tmp_path):
    datum = await activity_of(tmp_path, task_results=TASK_RESULTS, without_events=True)

    assert datum.state is DatumState.UNKNOWN
    assert datum.value is None
    assert str(runs_db(tmp_path)) in (datum.reason or '')
    assert 'no such table: events' in (datum.reason or '')


@pytest.mark.parametrize('written', [
    pytest.param({'events': [('yesterday', '3', 'task_started', {})]}, id='events-not-iso'),
    pytest.param({'events': [('2026-11-04T09:00:00', '3', 'task_started', {})]}, id='events-naive'),
    pytest.param(
        {'task_results': [('4', 'done', '2026-11-04T09:00:00')]}, id='task-results-naive',
    ),
])
async def test_a_malformed_timestamp_is_unknown_naming_it_and_the_runs_db(tmp_path, written):
    """A row the producer could not have written fails the read, named; it is not a bug."""
    datum = await activity_of(tmp_path, **written)

    assert datum.state is DatumState.UNKNOWN
    assert datum.value is None
    assert str(runs_db(tmp_path)) in (datum.reason or '')
    (timestamp,) = [row[0] if 'events' in written else row[2] for row in next(iter(written.values()))]
    assert repr(timestamp) in (datum.reason or '')


def test_every_events_query_is_bounded_by_an_index(tmp_path):
    """The store carries the producer's events indexes: the read model's fixture
    writer creates them, and orchestrator/tests/test_runs_read_contract.py holds
    them to a store the real EventStore wrote."""
    store = write_project_runs_db(tmp_path, events=EVENTS, task_results=TASK_RESULTS)
    reads = task_activity.activity_reads(NOW)
    events_queries = {
        name: query for name, query in reads._asdict().items() if 'FROM events' in query.sql
    }

    with closing(sqlite3.connect(store)) as conn:
        plans = {
            name: [row[-1] for row in conn.execute(f'EXPLAIN QUERY PLAN {query.sql}', query.params)]
            for name, query in events_queries.items()
        }

    assert events_queries
    for name, details in plans.items():
        touching = [detail for detail in details if 'events' in detail]
        assert touching, (name, details)
        assert all('idx_events_type' in d or 'idx_events_ts' in d for d in touching), (name, details)
        assert 'SCAN events' not in details, (name, details)
