"""Tests for shared/src/shared/runs_read/task_results.py (S22 beta, contract C5).

task_results_in_window builds a RunsQuery over runs.db's task_results table.
Its counted-outcome reading moved here from dashboard performance.py's
_READING_BY_OUTCOME. Boundary row 21 (D4b): a store whose task_results
predates task 8462's charter_class column is still served, through the
query's fallback.
"""
from __future__ import annotations

import contextlib
import sqlite3
from collections.abc import MutableMapping
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest

from shared.run_events import EventType
from shared.runs_read.events import events_of_types
from shared.runs_read.fixture import write_runs_db_fixture
from shared.runs_read.query import Read, RunsQuery, Unreadable, read_runs_db
from shared.runs_read.task_results import (
    COUNTED_OUTCOMES,
    DONE_OUTCOME,
    TaskResultRow,
    done_results_by_day,
    latest_done_result_per_task,
    review_cycle_totals,
    task_results_in_window,
)
from shared.task_transitions import WORKFLOW_OUTCOMES

pytestmark = pytest.mark.medium

_SINCE = datetime(2026, 3, 1, tzinfo=UTC)


def _at(seconds: int) -> str:
    return (_SINCE + timedelta(seconds=seconds)).isoformat()


def _read(db: Path, query: RunsQuery) -> list[TaskResultRow]:
    result = read_runs_db(db, query)
    assert isinstance(result, Read), result
    return list(result.value)


def test_counted_outcomes_are_workflow_outcomes():
    assert COUNTED_OUTCOMES <= WORKFLOW_OUTCOMES


def test_the_window_is_since_inclusive_until_exclusive_and_skips_unfinished_rows(tmp_path):
    db = write_runs_db_fixture(tmp_path / "runs.db", task_results=[
        {"task_id": "before", "completed_at": _at(-1)},
        {"task_id": "at-since", "completed_at": _at(0)},
        {"task_id": "inside", "completed_at": _at(5)},
        {"task_id": "at-until", "completed_at": _at(10)},
        {"task_id": "null", "completed_at": None},
        {"task_id": "blank", "completed_at": ""},
    ])

    rows = _read(db, task_results_in_window(since=_SINCE, until=_SINCE + timedelta(seconds=10)))
    open_ended = _read(db, task_results_in_window(since=_SINCE))

    assert [r.task_id for r in rows] == ["at-since", "inside"]
    assert [r.task_id for r in open_ended] == ["at-since", "inside", "at-until"]


def test_project_id_filters(tmp_path):
    db = write_runs_db_fixture(tmp_path / "runs.db", task_results=[
        {"task_id": "1", "project_id": "a", "completed_at": _at(1)},
        {"task_id": "2", "project_id": "b", "completed_at": _at(2)},
    ])

    rows = _read(db, task_results_in_window(since=_SINCE, project_id="b"))

    assert [r.task_id for r in rows] == ["2"]


def test_counted_only_drops_exactly_the_cancels_and_keeps_an_unknown_outcome(tmp_path):
    outcomes = sorted(WORKFLOW_OUTCOMES) + ["from-a-newer-orchestrator"]
    db = write_runs_db_fixture(tmp_path / "runs.db", task_results=[
        {"task_id": outcome, "outcome": outcome, "completed_at": _at(1)} for outcome in outcomes
    ])

    counted = _read(db, task_results_in_window(since=_SINCE))
    every = _read(db, task_results_in_window(since=_SINCE, counted_only=False))

    assert {r.outcome for r in counted} == (
        set(outcomes) - {"cancelled", "soft-cancelled"}
    )
    assert {r.outcome for r in every} == set(outcomes)


def test_rows_are_ordered_by_completed_at_then_task_id(tmp_path):
    db = write_runs_db_fixture(tmp_path / "runs.db", task_results=[
        {"run_id": "r", "task_id": "b", "completed_at": _at(2)},
        {"run_id": "r", "task_id": "c", "completed_at": _at(1)},
        {"run_id": "r", "task_id": "a", "completed_at": _at(2)},
    ])

    rows = _read(db, task_results_in_window(since=_SINCE))

    assert all(isinstance(r, TaskResultRow) for r in rows)
    assert [r.task_id for r in rows] == ["c", "a", "b"]


def test_a_task_result_row_is_typed(tmp_path):
    db = write_runs_db_fixture(tmp_path / "runs.db", task_results=[{
        "run_id": "run-1", "task_id": "9", "project_id": "p", "title": "T",
        "outcome": "blocked", "cost_usd": 2.5, "duration_ms": None,
        "completed_at": _at(3), "block_reason": "why", "block_phase": "verify",
        "charter_class": "fix",
    }])

    (row,) = _read(db, task_results_in_window(since=_SINCE))

    assert row.completed_at == _SINCE + timedelta(seconds=3)
    assert row.completed_at.tzinfo is not None
    assert row.outcome == "blocked"
    assert type(row.outcome) is str
    assert row.cost_usd == 2.5
    assert row.duration_ms is None
    assert row.agent_invocations == 0
    assert (row.run_id, row.project_id, row.title) == ("run-1", "p", "T")
    assert (row.block_reason, row.block_phase, row.charter_class) == ("why", "verify", "fix")


@pytest.mark.parametrize("bound", ["since", "until"])
def test_a_naive_bound_is_refused_naming_it(bound):
    naive = datetime(2026, 3, 1)

    with pytest.raises(ValueError) as excinfo:
        if bound == "since":
            task_results_in_window(since=naive)
        else:
            task_results_in_window(since=_SINCE, until=naive)

    assert repr(naive) in str(excinfo.value)


# --- boundary row 21: a store that predates task_results.charter_class -----

_PRE_8462_TASK_RESULTS = """
CREATE TABLE task_results (
    run_id              TEXT NOT NULL REFERENCES runs(run_id),
    task_id             TEXT NOT NULL,
    project_id          TEXT NOT NULL,
    title               TEXT,
    outcome             TEXT NOT NULL,
    cost_usd            REAL DEFAULT 0.0,
    duration_ms         INTEGER DEFAULT 0,
    agent_invocations   INTEGER DEFAULT 0,
    execute_iterations  INTEGER DEFAULT 0,
    verify_attempts     INTEGER DEFAULT 0,
    review_cycles       INTEGER DEFAULT 0,
    steward_cost_usd    REAL DEFAULT 0.0,
    steward_invocations INTEGER DEFAULT 0,
    completed_at        TEXT,
    block_reason        TEXT,
    block_phase         TEXT,
    PRIMARY KEY (run_id, task_id)
)
"""


def _pre_8462_store(tmp_path: Path) -> Path:
    db = write_runs_db_fixture(
        tmp_path / "runs.db", events=[{"event_type": EventType.task_started}]
    )
    with contextlib.closing(sqlite3.connect(db)) as conn:
        conn.execute("DROP TABLE task_results")
        conn.execute(_PRE_8462_TASK_RESULTS)
        conn.execute(
            "INSERT INTO task_results (run_id, task_id, project_id, outcome, completed_at) "
            "VALUES ('r', '1', 'p', 'done', ?)",
            (_at(1),),
        )
        conn.commit()
    return db


def test_a_pre_charter_class_store_is_served_through_the_fallback(tmp_path):
    db = _pre_8462_store(tmp_path)

    (row,) = _read(db, task_results_in_window(since=_SINCE))

    assert row.task_id == "1"
    assert row.charter_class is None


def test_a_query_requiring_charter_class_without_fallback_reads_as_schema_too_old(tmp_path):
    db = _pre_8462_store(tmp_path)
    primary = task_results_in_window(since=_SINCE)
    no_fallback = RunsQuery(
        sql=primary.sql,
        params=primary.params,
        decode=primary.decode,
        requires_columns=primary.requires_columns,
    )

    result = read_runs_db(db, no_fallback)

    assert isinstance(result, Unreadable)
    assert result.reason == "schema older than task_results.charter_class"


def test_an_events_query_on_a_pre_charter_class_store_is_served(tmp_path):
    db = _pre_8462_store(tmp_path)

    rows = _read(db, events_of_types([EventType.task_started]))

    assert len(rows) == 1


# --- review_cycle_totals -------------------------------------------------------


def _totals(db: Path, task_ids):
    result = read_runs_db(db, review_cycle_totals(task_ids))
    assert isinstance(result, Read), result
    return result.value


def test_review_cycle_totals_sum_every_run_of_a_task(tmp_path):
    db = write_runs_db_fixture(tmp_path / "runs.db", task_results=[
        {"run_id": "r1", "task_id": "7", "review_cycles": 1},
        {"run_id": "r2", "task_id": "7", "review_cycles": 2},
        {"run_id": "r1", "task_id": "8", "review_cycles": 5},
    ])

    assert dict(_totals(db, ["7"])) == {"7": 3}


def test_review_cycle_totals_leave_out_a_requested_task_with_no_rows(tmp_path):
    db = write_runs_db_fixture(tmp_path / "runs.db", task_results=[
        {"run_id": "r1", "task_id": "7", "review_cycles": 1},
    ])

    assert dict(_totals(db, ["7", "9"])) == {"7": 1}


def test_review_cycle_totals_of_only_null_cycles_are_none_not_zero(tmp_path):
    db = write_runs_db_fixture(tmp_path / "runs.db", task_results=[
        {"run_id": "r1", "task_id": "7", "review_cycles": None},
        {"run_id": "r2", "task_id": "7", "review_cycles": None},
    ])

    totals = _totals(db, ["7"])

    assert "7" in totals
    assert totals["7"] is None


def test_review_cycle_totals_of_no_tasks_are_empty(tmp_path):
    db = write_runs_db_fixture(tmp_path / "runs.db", task_results=[
        {"run_id": "r1", "task_id": "7", "review_cycles": 1},
    ])

    assert dict(_totals(db, [])) == {}


def test_review_cycle_totals_are_read_only(tmp_path):
    db = write_runs_db_fixture(tmp_path / "runs.db", task_results=[
        {"run_id": "r1", "task_id": "7", "review_cycles": 1},
    ])

    totals = _totals(db, ["7"])

    assert not isinstance(totals, MutableMapping)
    with pytest.raises(TypeError):
        _untyped_store(totals, "7", 2)


def _untyped_store(mapping, key, value):
    """A writer pyright does not check: the caller the read-only answer guards against."""
    mapping[key] = value


def _untyped_caller_totals(task_ids):
    """A caller pyright cannot protect: a bare str type-checks as Collection[str]."""
    return review_cycle_totals(task_ids)


def test_review_cycle_totals_refuse_a_plain_string_naming_it():
    with pytest.raises(TypeError) as excinfo:
        _untyped_caller_totals("7")

    assert "'7'" in str(excinfo.value)


# --- done completions -----------------------------------------------------------


def _value(db: Path, query: RunsQuery):
    result = read_runs_db(db, query)
    assert isinstance(result, Read), result
    return result.value


def test_done_outcome_is_a_workflow_outcome():
    assert DONE_OUTCOME in WORKFLOW_OUTCOMES


def test_latest_done_result_per_task_maps_each_task_to_its_newest_done_completion(tmp_path):
    db = write_runs_db_fixture(tmp_path / "runs.db", task_results=[
        {"run_id": "r1", "task_id": "1", "outcome": DONE_OUTCOME, "completed_at": _at(1)},
        {"run_id": "r2", "task_id": "1", "outcome": DONE_OUTCOME, "completed_at": _at(9)},
        {"run_id": "r3", "task_id": "1", "outcome": "blocked", "completed_at": _at(20)},
        {"run_id": "r1", "task_id": "2", "outcome": DONE_OUTCOME, "completed_at": _at(4)},
        {"run_id": "r1", "task_id": "3", "outcome": DONE_OUTCOME, "completed_at": None},
        {"run_id": "r1", "task_id": "4", "outcome": "escalated", "completed_at": _at(5)},
    ])

    latest = _value(db, latest_done_result_per_task())

    assert dict(latest) == {
        "1": _SINCE + timedelta(seconds=9),
        "2": _SINCE + timedelta(seconds=4),
    }
    assert all(at.tzinfo is not None for at in latest.values())


@pytest.mark.parametrize("completed_at", ["2026-03-01T12:00:00", "yesterday"])
def test_latest_done_result_per_task_names_a_completion_time_that_is_not_aware_iso(
    tmp_path, completed_at,
):
    """The read model's one timestamp rule: a runs.db timestamp carries its offset."""
    db = write_runs_db_fixture(tmp_path / "runs.db", task_results=[
        {"task_id": "7", "outcome": DONE_OUTCOME, "completed_at": completed_at},
    ])

    with pytest.raises(ValueError) as excinfo:
        read_runs_db(db, latest_done_result_per_task())

    assert "task 7" in str(excinfo.value)
    assert repr(completed_at) in str(excinfo.value)


@pytest.mark.parametrize("completed_at", ["2026-03-02T12:00:00", "2026-03-02 later"])
def test_a_task_result_whose_completion_time_is_not_aware_iso_names_the_row(
    tmp_path, completed_at,
):
    db = write_runs_db_fixture(tmp_path / "runs.db", task_results=[
        {"run_id": "run-1", "task_id": "7", "completed_at": completed_at},
    ])

    with pytest.raises(ValueError) as excinfo:
        read_runs_db(db, task_results_in_window(since=_SINCE))

    assert "run run-1 task 7" in str(excinfo.value)
    assert repr(completed_at) in str(excinfo.value)


def test_latest_done_result_per_task_is_none_when_the_table_is_absent(tmp_path):
    db = write_runs_db_fixture(
        tmp_path / "runs.db", events=[{"event_type": EventType.task_started}]
    )
    with contextlib.closing(sqlite3.connect(db)) as conn:
        conn.execute("DROP TABLE task_results")
        conn.commit()

    result = read_runs_db(db, latest_done_result_per_task())

    assert result == Read(None)


def test_latest_done_result_per_task_is_none_when_completed_at_is_missing(tmp_path):
    db = write_runs_db_fixture(tmp_path / "runs.db")
    with contextlib.closing(sqlite3.connect(db)) as conn:
        conn.execute("DROP TABLE task_results")
        conn.execute(
            "CREATE TABLE task_results (run_id TEXT NOT NULL, task_id TEXT NOT NULL, "
            "outcome TEXT NOT NULL)"
        )
        conn.execute("INSERT INTO task_results VALUES ('r', '1', 'done')")
        conn.commit()

    result = read_runs_db(db, latest_done_result_per_task())

    assert result == Read(None)


def test_latest_done_result_per_task_on_a_pre_charter_class_store_is_read(tmp_path):
    db = _pre_8462_store(tmp_path)

    latest = _value(db, latest_done_result_per_task())

    assert dict(latest) == {"1": _SINCE + timedelta(seconds=1)}


def test_done_results_by_day_counts_done_rows_by_completion_date(tmp_path):
    day_one = datetime(2026, 3, 1, 23, 59, tzinfo=UTC).isoformat()
    day_two = datetime(2026, 3, 2, 0, 1, tzinfo=UTC).isoformat()
    db = write_runs_db_fixture(tmp_path / "runs.db", task_results=[
        {"run_id": "r1", "task_id": "1", "outcome": DONE_OUTCOME, "completed_at": day_one},
        {"run_id": "r1", "task_id": "2", "outcome": DONE_OUTCOME, "completed_at": day_one},
        {"run_id": "r1", "task_id": "3", "outcome": DONE_OUTCOME, "completed_at": day_two},
        {"run_id": "r1", "task_id": "4", "outcome": "blocked", "completed_at": day_two},
        {"run_id": "r1", "task_id": "5", "outcome": DONE_OUTCOME, "completed_at": None},
        {"run_id": "r1", "task_id": "6", "outcome": DONE_OUTCOME, "completed_at": ""},
    ])

    counts = _value(db, done_results_by_day())

    assert dict(counts) == {"2026-03-01": 2, "2026-03-02": 1}
    assert not isinstance(counts, MutableMapping)


def test_done_results_by_day_of_an_empty_table_is_empty(tmp_path):
    db = write_runs_db_fixture(tmp_path / "runs.db")

    assert dict(_value(db, done_results_by_day())) == {}
