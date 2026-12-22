"""A project's orchestrator runs.db for the dashboard tests, written through the read model's writer.

No DDL lives here. The store is written by
shared/src/shared/runs_read/fixture.py::write_runs_db_fixture, whose schema
orchestrator/tests/test_runs_read_contract.py holds to the real producers', at
the path shared/src/shared/project_layout.py::runs_db locates. This module keeps
only the tuple shorthand the dashboard tests write rows in, and its conventions:
an event or task result belongs to run ``run-<task id>``, and a task result to
project ``fixture``.
"""

from __future__ import annotations

import json
import sqlite3
from collections.abc import Iterable, Mapping
from contextlib import closing
from datetime import datetime
from pathlib import Path
from typing import Any

from shared.project_layout import runs_db
from shared.runs_read.fixture import write_runs_db_fixture

EventRow = tuple[datetime | str, str | None, str, Mapping[str, Any] | str]
"""(timestamp, task_id, event_type, data): a mapping is JSON-encoded, a string is stored verbatim."""

TaskResultRow = tuple[str, str, datetime | str | None]
"""(task_id, outcome, completed_at)."""

FIXTURE_PROJECT_ID = 'fixture'
"""The project_id every shorthand task result is written under."""


def _text(instant: datetime | str | None) -> str | None:
    return instant.isoformat() if isinstance(instant, datetime) else instant


def _data(data: Mapping[str, Any] | str) -> str:
    return data if isinstance(data, str) else json.dumps(dict(data))


def _event(row: EventRow | Mapping[str, object]) -> Mapping[str, object]:
    """A shorthand tuple as the fixture writer's column mapping; a mapping is passed through."""
    if isinstance(row, Mapping):
        return row
    timestamp, task_id, event_type, data = row
    return {
        'timestamp': _text(timestamp),
        'run_id': f'run-{task_id}',
        'task_id': task_id,
        'event_type': event_type,
        'data': _data(data),
    }


def _task_result(row: TaskResultRow) -> Mapping[str, object]:
    task_id, outcome, completed_at = row
    return {
        'run_id': f'run-{task_id}',
        'task_id': task_id,
        'project_id': FIXTURE_PROJECT_ID,
        'outcome': outcome,
        'completed_at': _text(completed_at),
    }


def write_project_runs_db(
    root: Path,
    events: Iterable[EventRow | Mapping[str, object]] = (),
    task_results: Iterable[TaskResultRow] = (),
    *,
    runs: Iterable[Mapping[str, object]] = (),
    invocations: Iterable[Mapping[str, object]] = (),
    flake_occurrence: Iterable[Mapping[str, object]] = (),
) -> Path:
    """Create *root*'s runs.db holding the given rows; return its path.

    *events* are shorthand tuples or, for a column the shorthand lacks (phase,
    duration_ms), the fixture writer's column mappings. *runs*, *invocations*
    and *flake_occurrence* are column mappings. Every table the read model
    queries is created, empty when given no rows.
    """
    return write_runs_db_fixture(
        runs_db(root),
        events=[_event(row) for row in events],
        task_results=[_task_result(row) for row in task_results],
        runs=runs,
        invocations=invocations,
        flake_occurrence=flake_occurrence,
    )


def append_events(store: Path, events: Iterable[EventRow]) -> None:
    """Append *events* to an existing runs.db, after every row already in it."""
    with closing(sqlite3.connect(store)) as conn:
        conn.executemany(
            'INSERT INTO events (timestamp, run_id, task_id, event_type, data) VALUES (?, ?, ?, ?, ?)',
            [
                (_text(timestamp), f'run-{task_id}', task_id, event_type, _data(data))
                for timestamp, task_id, event_type, data in events
            ],
        )
        conn.commit()


def drop_tables(store: Path, *tables: str) -> Path:
    """Drop each of *tables* from *store*: a runs.db written before its producer made them."""
    with closing(sqlite3.connect(store)) as conn:
        for table in tables:
            conn.execute(f'DROP TABLE {table}')
        conn.commit()
    return store
