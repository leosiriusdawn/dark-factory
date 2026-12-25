"""Tests for shared/src/shared/runs_read/fixture.py::write_runs_db_fixture (S22 beta).

The read model's fixture writer: a runs.db with the six tables the read
model queries, rows given as column mappings, NOT NULL columns defaulted.
Its DDL is held to the real producers by
orchestrator/tests/test_runs_read_contract.py; here it is read back with raw
sqlite3.
"""
from __future__ import annotations

import contextlib
import json
import sqlite3
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest

from shared.run_events import EventType
from shared.runs_read.events import events_of_types
from shared.runs_read.fixture import write_runs_db_fixture

pytestmark = pytest.mark.medium

_TABLES = {
    "events", "task_results", "runs", "invocations", "account_events", "scheduler_state",
    "flake_occurrence",
}


def _rows(path: Path, sql: str) -> list[sqlite3.Row]:
    with contextlib.closing(sqlite3.connect(path)) as conn:
        conn.row_factory = sqlite3.Row
        return conn.execute(sql).fetchall()


def test_an_empty_call_creates_every_table_and_missing_parents(tmp_path):
    db = tmp_path / "a" / "b" / "runs.db"

    write_runs_db_fixture(db)

    names = {
        row["name"]
        for row in _rows(db, "SELECT name FROM sqlite_master WHERE type = 'table'")
    }
    assert names >= _TABLES


def test_an_events_window_read_on_the_fixture_searches_an_index(tmp_path):
    """The fixture carries the events indexes, so a test can check a query's plan."""
    db = write_runs_db_fixture(
        tmp_path / "runs.db",
        events=[{"event_type": EventType.merge_attempt, "data": {"outcome": "done"}}],
    )
    query = events_of_types(
        [EventType.merge_attempt], since=datetime(2026, 1, 1, tzinfo=UTC),
    )

    with contextlib.closing(sqlite3.connect(db)) as conn:
        details = [row[-1] for row in conn.execute(f"EXPLAIN QUERY PLAN {query.sql}", query.params)]

    assert any("USING INDEX" in detail for detail in details), details
    assert "SCAN events" not in details, details


def test_rows_round_trip(tmp_path):
    db = tmp_path / "runs.db"

    write_runs_db_fixture(
        db,
        task_results=[{"run_id": "r1", "task_id": "7", "project_id": "p", "outcome": "blocked",
                       "cost_usd": 1.5, "charter_class": "c", "completed_at": "2026-01-02T00:00:00+00:00"}],
        runs=[{"run_id": "r1", "project_id": "p", "started_at": "2026-01-01T00:00:00+00:00",
               "code_sha": "abc"}],
        invocations=[{"run_id": "r1", "project_id": "p", "account_name": "max-a", "model": "m",
                      "role": "implementer", "cost_usd": 0.25, "started_at": "s", "completed_at": "c"}],
        account_events=[{"account_name": "max-a", "event_type": "cap_hit", "details": "{}",
                         "created_at": "2026-01-01T00:00:00+00:00"}],
    )

    result = _rows(db, "SELECT * FROM task_results")
    assert [dict(r) for r in result] == [{
        "run_id": "r1", "task_id": "7", "project_id": "p", "title": None, "outcome": "blocked",
        "cost_usd": 1.5, "duration_ms": 0, "agent_invocations": 0, "execute_iterations": 0,
        "verify_attempts": 0, "review_cycles": 0, "steward_cost_usd": 0.0,
        "steward_invocations": 0, "completed_at": "2026-01-02T00:00:00+00:00",
        "block_reason": None, "block_phase": None, "charter_class": "c",
    }]
    (run,) = _rows(db, "SELECT run_id, project_id, started_at, code_sha FROM runs")
    assert tuple(run) == ("r1", "p", "2026-01-01T00:00:00+00:00", "abc")
    (invocation,) = _rows(db, "SELECT account_name, model, role, cost_usd FROM invocations")
    assert tuple(invocation) == ("max-a", "m", "implementer", 0.25)
    (event,) = _rows(db, "SELECT account_name, event_type, details, created_at FROM account_events")
    assert tuple(event) == ("max-a", "cap_hit", "{}", "2026-01-01T00:00:00+00:00")


def test_a_scheduler_state_row_round_trips_with_its_not_null_columns_defaulted(tmp_path):
    db = tmp_path / "runs.db"

    write_runs_db_fixture(db, scheduler_state=[{"project_id": "p", "pause_class": "operator"}])

    (row,) = _rows(db, "SELECT * FROM scheduler_state")
    stored = dict(row)
    assert stored["project_id"] == "p"
    assert stored["pause_class"] == "operator"
    assert isinstance(stored["pause_reason"], str) and stored["pause_reason"]
    assert isinstance(stored["pause_at"], str) and stored["pause_at"]
    assert isinstance(stored["set_by_run_id"], str) and stored["set_by_run_id"]
    assert stored["ewa_value"] is None
    assert stored["hold_owner"] is None
    assert stored["expires_at"] is None


def test_event_timestamps_default_to_distinct_ascending_aware_utc(tmp_path):
    db = tmp_path / "runs.db"

    write_runs_db_fixture(db, events=[{"event_type": EventType.task_started} for _ in range(3)])

    stamps = [r["timestamp"] for r in _rows(db, "SELECT timestamp FROM events ORDER BY id")]
    parsed = [datetime.fromisoformat(s) for s in stamps]
    assert len(set(stamps)) == 3
    assert parsed == sorted(parsed)
    assert all(p.utcoffset() == timedelta(0) for p in parsed)


def test_event_run_id_defaults(tmp_path):
    db = tmp_path / "runs.db"

    write_runs_db_fixture(db, events=[{"event_type": EventType.task_started}])

    (row,) = _rows(db, "SELECT run_id FROM events")
    assert row["run_id"]


def test_event_type_is_stored_as_its_value(tmp_path):
    db = tmp_path / "runs.db"

    write_runs_db_fixture(
        db, events=[{"event_type": EventType.task_started}, {"event_type": "retired_kind"}]
    )

    types = [r["event_type"] for r in _rows(db, "SELECT event_type FROM events ORDER BY id")]
    assert types == [EventType.task_started.value, "retired_kind"]
    assert all(type(t) is str for t in types)


def test_event_data_mapping_is_json_and_a_string_is_verbatim(tmp_path):
    db = tmp_path / "runs.db"

    write_runs_db_fixture(
        db,
        events=[
            {"event_type": "a", "data": {"k": [1, 2]}},
            {"event_type": "b", "data": "not json at all"},
            {"event_type": "c"},
        ],
    )

    data = [r["data"] for r in _rows(db, "SELECT data FROM events ORDER BY id")]
    assert json.loads(data[0]) == {"k": [1, 2]}
    assert data[1] == "not json at all"
    assert data[2] == "{}"


@pytest.mark.parametrize(
    ("table", "columns"),
    [
        ("task_results", ("run_id", "project_id", "outcome")),
        ("runs", ("project_id", "started_at")),
        ("invocations", ("account_name", "model", "role", "started_at", "completed_at")),
        ("account_events", ("account_name", "event_type", "created_at")),
        ("flake_occurrence", ("observed_at", "test_id", "project_id", "verdict", "call_site")),
    ],
)
def test_not_null_columns_are_defaulted(tmp_path, table, columns):
    db = tmp_path / "runs.db"

    write_runs_db_fixture(db, **{table: [{}]})

    (row,) = _rows(db, f"SELECT {', '.join(columns)} FROM {table}")
    assert all(row[c] is not None for c in columns)


def test_a_flake_occurrence_row_round_trips(tmp_path):
    db = tmp_path / "runs.db"

    write_runs_db_fixture(db, flake_occurrence=[{
        "observed_at": "2026-01-02T00:00:00+00:00", "test_id": "tests/test_a.py::test_one",
        "project_id": "p", "verdict": "passes_in_isolation", "call_site": "merge_gate",
        "task_id": "7", "psi_cpu_some10": 1.5,
    }])

    (row,) = _rows(db, "SELECT * FROM flake_occurrence")
    stored = dict(row)
    assert stored["id"] == 1
    assert (stored["test_id"], stored["verdict"], stored["call_site"], stored["task_id"]) == (
        "tests/test_a.py::test_one", "passes_in_isolation", "merge_gate", "7",
    )
    assert stored["psi_cpu_some10"] == 1.5
    assert stored["detail"] == "{}"
    assert stored["merge_sha"] is None


def test_a_flake_occurrence_row_naming_an_unknown_column_is_refused(tmp_path):
    db = tmp_path / "runs.db"

    with pytest.raises(ValueError) as excinfo:
        write_runs_db_fixture(db, flake_occurrence=[{"test_id": "t", "no_such_column": 1}])

    assert "flake_occurrence" in str(excinfo.value)
    assert "no_such_column" in str(excinfo.value)
    assert not db.exists()


def test_a_row_naming_an_unknown_column_is_refused_before_writing(tmp_path):
    db = tmp_path / "runs.db"

    with pytest.raises(ValueError) as excinfo:
        write_runs_db_fixture(db, runs=[{"project_id": "p", "no_such_column": 1}])

    assert "runs" in str(excinfo.value)
    assert "no_such_column" in str(excinfo.value)
    assert not db.exists()


def test_an_existing_path_is_refused(tmp_path):
    db = tmp_path / "runs.db"
    db.write_bytes(b"precious")

    with pytest.raises(FileExistsError) as excinfo:
        write_runs_db_fixture(db)

    assert str(db) in str(excinfo.value)
    assert db.read_bytes() == b"precious"


def test_an_events_row_without_event_type_fails_and_leaves_no_file(tmp_path):
    db = tmp_path / "runs.db"

    for _ in range(2):
        with pytest.raises(sqlite3.IntegrityError) as excinfo:
            write_runs_db_fixture(db, events=[{}])

        assert "event_type" in str(excinfo.value)
        assert not db.exists()
