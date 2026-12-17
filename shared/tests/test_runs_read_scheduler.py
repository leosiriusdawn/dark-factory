"""Tests for shared/src/shared/runs_read/scheduler.py (S22 rho2, contract C5).

scheduler_state_rows reads runs.db's scheduler_state pause rows, typed; each
DB here is written with write_runs_db_fixture and read through read_runs_db.
"""
from __future__ import annotations

import contextlib
import dataclasses
import sqlite3
from pathlib import Path

import pytest

from shared.runs_read.fixture import write_runs_db_fixture
from shared.runs_read.query import Read, Unreadable, read_runs_db
from shared.runs_read.scheduler import (
    MalformedSchedulerStateRow,
    SchedulerStateRow,
    scheduler_state_rows,
)

pytestmark = pytest.mark.medium


def _rows(db: Path) -> list[SchedulerStateRow]:
    result = read_runs_db(db, scheduler_state_rows())
    assert isinstance(result, Read), result
    return result.value


def test_rows_come_back_typed_latest_pause_at_first(tmp_path):
    db = write_runs_db_fixture(tmp_path / "runs.db", scheduler_state=[
        {"project_id": "a", "pause_reason": "halted", "pause_at": "2026-03-01T10:00:00+00:00",
         "pause_class": "operator"},
        {"project_id": "b", "pause_reason": "cap", "pause_at": "2026-03-01T12:00:00+00:00",
         "pause_class": "usage_cap"},
    ])

    rows = _rows(db)

    assert rows == [
        SchedulerStateRow("b", "cap", "2026-03-01T12:00:00+00:00", "usage_cap"),
        SchedulerStateRow("a", "halted", "2026-03-01T10:00:00+00:00", "operator"),
    ]


def test_a_row_is_frozen_and_keeps_pause_at_as_stored_text(tmp_path):
    db = write_runs_db_fixture(tmp_path / "runs.db", scheduler_state=[
        {"project_id": "a", "pause_reason": "halted", "pause_at": "not a time"},
    ])

    (row,) = _rows(db)

    assert row.pause_at == "not a time"
    with pytest.raises(dataclasses.FrozenInstanceError):
        _untyped_assign(row, "other")


def _untyped_assign(row, reason):
    """A writer pyright does not check: the caller the frozen row guards against."""
    row.pause_reason = reason


def test_a_null_pause_class_is_none(tmp_path):
    db = write_runs_db_fixture(tmp_path / "runs.db", scheduler_state=[
        {"project_id": "a", "pause_reason": "halted", "pause_at": "2026-03-01T10:00:00+00:00"},
    ])

    (row,) = _rows(db)

    assert row.pause_class is None


def test_an_empty_table_is_no_rows(tmp_path):
    db = write_runs_db_fixture(tmp_path / "runs.db")

    assert _rows(db) == []


def test_a_blob_pause_reason_is_malformed_naming_the_project_and_column(tmp_path):
    db = write_runs_db_fixture(tmp_path / "runs.db", scheduler_state=[
        {"project_id": "proj-x", "pause_reason": b"\x00\x01", "pause_at": "2026-03-01T10:00:00+00:00"},
    ])

    with pytest.raises(MalformedSchedulerStateRow) as excinfo:
        read_runs_db(db, scheduler_state_rows())

    assert isinstance(excinfo.value, ValueError)
    assert "proj-x" in str(excinfo.value)
    assert "pause_reason" in str(excinfo.value)


def test_a_store_without_the_table_is_unreadable(tmp_path):
    db = tmp_path / "runs.db"
    with contextlib.closing(sqlite3.connect(db)) as conn:
        conn.execute("CREATE TABLE events (id INTEGER PRIMARY KEY)")
        conn.commit()

    result = read_runs_db(db, scheduler_state_rows())

    assert isinstance(result, Unreadable), result
