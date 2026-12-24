"""Tests for shared/src/shared/runs_read/events.py (S22 beta, contract C5).

events_of_types and events_of_any_type build RunsQuery values over runs.db's
events table; each DB here is written with write_runs_db_fixture and read
through read_runs_db.
"""
from __future__ import annotations

import contextlib
import sqlite3
from collections.abc import MutableMapping
from datetime import UTC, datetime, timedelta, timezone
from pathlib import Path
from typing import TypeVar

import pytest

from shared.run_events import EventType
from shared.runs_read.events import (
    EventRow,
    MalformedEventRow,
    NewestEvents,
    decode_event_row,
    events_of_any_type,
    events_of_types,
    first_event_at,
    latest_event_per_task,
    newest_events_per_type,
    tasks_with_event,
)
from shared.runs_read.fixture import write_runs_db_fixture
from shared.runs_read.query import Read, RunsQuery, read_runs_db

pytestmark = pytest.mark.medium

T = TypeVar("T")

_STARTED = EventType.task_started
_END = EventType.invocation_end
_PHASE = EventType.phase_enter


def _read(db: Path, query: RunsQuery[T]) -> T:
    result = read_runs_db(db, query)
    assert isinstance(result, Read), result
    return result.value


def _db(tmp_path: Path, events) -> Path:
    return write_runs_db_fixture(tmp_path / "runs.db", events=events)


def test_only_rows_of_the_given_types_come_back(tmp_path):
    db = _db(tmp_path, [{"event_type": t} for t in (_STARTED, _END, _PHASE, _STARTED)])

    rows = _read(db, events_of_types([_STARTED, _PHASE]))

    assert [r.event_type for r in rows] == [_STARTED, _PHASE, _STARTED]


def test_since_is_inclusive_and_until_exclusive_on_the_producers_spelling(tmp_path):
    """The producer writes datetime.now(UTC).isoformat(): microseconds when
    nonzero, none at a whole second, so both spellings meet at the boundary."""
    stamps = [
        "2026-03-01T11:59:59.999999+00:00",
        "2026-03-01T12:00:00+00:00",
        "2026-03-01T12:00:00.250000+00:00",
        "2026-03-01T12:00:01+00:00",
    ]
    db = _db(tmp_path, [{"event_type": _STARTED, "timestamp": s} for s in stamps])
    boundary = datetime(2026, 3, 1, 12, 0, 0, tzinfo=UTC)

    since_rows = _read(db, events_of_types([_STARTED], since=boundary))
    until_rows = _read(
        db, events_of_types([_STARTED], until=boundary + timedelta(microseconds=250000))
    )
    window_rows = _read(
        db,
        events_of_types([_STARTED], since=boundary, until=boundary + timedelta(seconds=1)),
    )

    assert [r.timestamp.isoformat() for r in since_rows] == stamps[1:]
    assert [r.timestamp.isoformat() for r in until_rows] == stamps[:2]
    assert [r.timestamp.isoformat() for r in window_rows] == stamps[1:3]


def test_a_bound_in_another_zone_is_compared_in_utc(tmp_path):
    stamps = ["2026-03-01T11:00:00+00:00", "2026-03-01T13:00:00+00:00"]
    db = _db(tmp_path, [{"event_type": _STARTED, "timestamp": s} for s in stamps])
    noon_utc_in_plus_two = datetime(2026, 3, 1, 14, 0, tzinfo=timezone(timedelta(hours=2)))

    rows = _read(db, events_of_types([_STARTED], since=noon_utc_in_plus_two))

    assert [r.timestamp.isoformat() for r in rows] == stamps[1:]


def test_task_ids_filter(tmp_path):
    db = _db(tmp_path, [{"event_type": _STARTED, "task_id": t} for t in ("1", "2", "3", None)])

    rows = _read(db, events_of_types([_STARTED], task_ids=["1", "3"]))

    assert [r.task_id for r in rows] == ["1", "3"]


def test_order_is_ascending_by_default_and_descending_when_asked(tmp_path):
    db = _db(tmp_path, [{"event_type": _STARTED} for _ in range(3)])

    ascending = _read(db, events_of_types([_STARTED]))
    descending = _read(db, events_of_types([_STARTED], newest_first=True))

    assert [r.id for r in ascending] == [1, 2, 3]
    assert [r.id for r in descending] == [3, 2, 1]


def test_limit_caps_the_count(tmp_path):
    db = _db(tmp_path, [{"event_type": _STARTED} for _ in range(5)])

    rows = _read(db, events_of_types([_STARTED], newest_first=True, limit=2))

    assert [r.id for r in rows] == [5, 4]


def test_an_event_row_is_typed(tmp_path):
    db = _db(tmp_path, [{
        "event_type": _END,
        "run_id": "run-7",
        "task_id": "42",
        "timestamp": "2026-03-01T12:00:00.5+00:00",
        "data": {"turns": 3, "model": "m"},
    }])

    (row,) = _read(db, events_of_types([_END]))

    assert type(row.id) is int
    assert row.timestamp == datetime(2026, 3, 1, 12, 0, 0, 500000, tzinfo=UTC)
    assert row.timestamp.tzinfo is not None
    assert row.run_id == "run-7"
    assert row.task_id == "42"
    assert row.event_type is _END
    assert dict(row.data) == {"turns": 3, "model": "m"}
    assert not isinstance(row.data, MutableMapping)
    assert row.duration_ms is None


def test_an_event_row_carries_its_duration(tmp_path):
    db = _db(tmp_path, [{"event_type": _END, "duration_ms": 1500}, {"event_type": _END}])

    rows = _read(db, events_of_types([_END]))

    assert [r.duration_ms for r in rows] == [1500, None]
    assert type(rows[0].duration_ms) is int


def test_a_retired_event_type_stays_a_plain_string(tmp_path):
    """events_of_types only selects members; events_of_any_type reads every
    row, so a retired type reaches the decode beside a member."""
    db = _db(tmp_path, [{"event_type": _STARTED}, {"event_type": "drift_check_deferred"}])

    rows = _read(db, events_of_any_type())

    assert [r.event_type for r in rows] == [_STARTED, "drift_check_deferred"]
    assert rows[0].event_type is _STARTED
    assert type(rows[1].event_type) is str


@pytest.mark.parametrize("payload", [None, "{}"])
def test_an_empty_payload_is_an_empty_mapping(tmp_path, payload):
    db = _db(tmp_path, [{"event_type": _STARTED, "data": payload}])

    (row,) = _read(db, events_of_types([_STARTED]))

    assert dict(row.data) == {}


def test_a_payload_that_is_not_an_object_names_the_row(tmp_path):
    db = _db(tmp_path, [{"event_type": _STARTED, "data": "[1, 2]"}])

    with pytest.raises(MalformedEventRow) as excinfo:
        read_runs_db(db, events_of_types([_STARTED]))

    assert "events row 1:" in str(excinfo.value)


def test_after_id_returns_only_rows_past_the_cursor(tmp_path):
    db = _db(tmp_path, [{"event_type": _STARTED} for _ in range(5)])

    rows = _read(db, events_of_types([_STARTED], after_id=2))

    assert [r.id for r in rows] == [3, 4, 5]


def test_after_id_with_limit_is_the_next_page_in_id_order(tmp_path):
    db = _db(tmp_path, [{"event_type": t} for t in (_STARTED, _END, _STARTED, _STARTED, _STARTED)])

    first = _read(db, events_of_types([_STARTED], after_id=0, limit=2))
    second = _read(db, events_of_types([_STARTED], after_id=first[-1].id, limit=2))

    assert [r.id for r in first] == [1, 3]
    assert [r.id for r in second] == [4, 5]


def test_an_event_row_carries_its_phase(tmp_path):
    db = _db(tmp_path, [
        {"event_type": _PHASE, "phase": "execute"},
        {"event_type": _PHASE},
    ])

    rows = _read(db, events_of_types([_PHASE]))

    assert rows[0].phase == "execute"
    assert rows[1].phase is None


def test_events_of_any_type_returns_every_row_in_id_order(tmp_path):
    db = _db(tmp_path, [{"event_type": t} for t in (_STARTED, "retired_kind", _END)])

    rows = _read(db, events_of_any_type())

    assert [r.id for r in rows] == [1, 2, 3]
    assert [r.event_type for r in rows] == [_STARTED, "retired_kind", _END]


def test_events_of_any_type_newest_first_with_limit_one_is_the_highest_id(tmp_path):
    db = _db(tmp_path, [{"event_type": t} for t in (_STARTED, _END, "retired_kind")])

    (row,) = _read(db, events_of_any_type(newest_first=True, limit=1))

    assert row.id == 3
    assert row.event_type == "retired_kind"


def test_events_of_any_type_filters_on_window_tasks_and_cursor(tmp_path):
    stamps = [
        "2026-03-01T11:00:00+00:00",
        "2026-03-01T12:00:00+00:00",
        "2026-03-01T13:00:00+00:00",
        "2026-03-01T14:00:00+00:00",
    ]
    db = _db(tmp_path, [
        {"event_type": t, "timestamp": s, "task_id": task}
        for t, s, task in zip((_STARTED, _END, "retired_kind", _PHASE), stamps, ("1", "2", "1", "1"), strict=True)
    ])

    rows = _read(db, events_of_any_type(
        since=datetime(2026, 3, 1, 11, 30, tzinfo=UTC),
        until=datetime(2026, 3, 1, 14, 0, tzinfo=UTC),
        task_ids=["1"],
    ))
    paged = _read(db, events_of_any_type(after_id=3))

    assert [r.id for r in rows] == [3]
    assert [r.id for r in paged] == [4]


def test_a_payload_that_is_not_json_names_the_row(tmp_path):
    db = _db(tmp_path, [{"event_type": _STARTED}, {"event_type": _STARTED, "data": "{not json"}])

    with pytest.raises(MalformedEventRow) as excinfo:
        read_runs_db(db, events_of_types([_STARTED]))

    assert "events row 2:" in str(excinfo.value)


def test_a_timestamp_that_is_not_iso_names_the_row(tmp_path):
    db = _db(tmp_path, [{"event_type": _STARTED, "timestamp": "yesterday"}])

    with pytest.raises(MalformedEventRow) as excinfo:
        read_runs_db(db, events_of_any_type())

    assert "events row 1:" in str(excinfo.value)


def test_a_row_timestamp_without_an_offset_decodes_naive(tmp_path):
    """A row consumer judges such a row itself (client-feed skips it), so the row decodes."""
    db = _db(tmp_path, [{"event_type": _STARTED, "timestamp": "2026-03-01T12:00:00"}])

    (row,) = _read(db, events_of_any_type())

    assert row.timestamp == datetime(2026, 3, 1, 12, 0)
    assert row.timestamp.tzinfo is None


# --- construction ------------------------------------------------------------


def test_empty_types_are_refused():
    with pytest.raises(ValueError):
        events_of_types([])


def _untyped_caller_selects(types):
    """A caller pyright does not check, such as one passing a value read from
    json or argparse: the caller the runtime member guard exists for."""
    return events_of_types(types)


def test_a_plain_string_type_is_refused_naming_it():
    with pytest.raises(TypeError) as excinfo:
        _untyped_caller_selects([_STARTED, "task_started"])

    assert "'task_started'" in str(excinfo.value)


def _untyped_caller_filters(task_ids):
    """A caller pyright cannot protect: a str IS a Collection[str], so a lone
    task id passed bare type-checks and would split into its characters."""
    return events_of_types([_STARTED], task_ids=task_ids)


def test_a_plain_string_task_ids_is_refused_naming_it():
    with pytest.raises(TypeError) as excinfo:
        _untyped_caller_filters("4242")

    assert "'4242'" in str(excinfo.value)


@pytest.mark.parametrize("bound", ["since", "until"])
def test_a_naive_bound_is_refused_naming_it(bound):
    naive = datetime(2026, 3, 1, 12, 0)

    with pytest.raises(ValueError) as excinfo:
        if bound == "since":
            events_of_types([_STARTED], since=naive)
        else:
            events_of_types([_STARTED], until=naive)

    assert repr(naive) in str(excinfo.value)


@pytest.mark.parametrize("limit", [0, -1])
def test_a_limit_below_one_is_refused_naming_it(limit):
    with pytest.raises(ValueError) as excinfo:
        events_of_types([_STARTED], limit=limit)

    assert str(limit) in str(excinfo.value)


def _untyped_any_type_filters(task_ids):
    return events_of_any_type(task_ids=task_ids)


def test_events_of_any_type_refuses_a_plain_string_task_ids_naming_it():
    with pytest.raises(TypeError) as excinfo:
        _untyped_any_type_filters("4242")

    assert "'4242'" in str(excinfo.value)


@pytest.mark.parametrize("bound", ["since", "until"])
def test_events_of_any_type_refuses_a_naive_bound_naming_it(bound):
    naive = datetime(2026, 3, 1, 12, 0)

    with pytest.raises(ValueError) as excinfo:
        if bound == "since":
            events_of_any_type(since=naive)
        else:
            events_of_any_type(until=naive)

    assert repr(naive) in str(excinfo.value)


@pytest.mark.parametrize("limit", [0, -1])
def test_events_of_any_type_refuses_a_limit_below_one_naming_it(limit):
    with pytest.raises(ValueError) as excinfo:
        events_of_any_type(limit=limit)

    assert str(limit) in str(excinfo.value)


# --- decode_event_row ----------------------------------------------------------


def _raw_rows(db: Path) -> list[sqlite3.Row]:
    with contextlib.closing(sqlite3.connect(db)) as conn:
        conn.row_factory = sqlite3.Row
        return conn.execute(
            "SELECT id, timestamp, run_id, task_id, event_type, phase, data, duration_ms "
            "FROM events ORDER BY id"
        ).fetchall()


def test_decode_event_row_decodes_a_row_as_events_of_types_does(tmp_path):
    db = _db(tmp_path, [
        {"event_type": _END, "run_id": "run-7", "task_id": "42", "phase": "execute",
         "data": {"turns": 3}, "duration_ms": 250},
        {"event_type": "retired_kind"},
    ])

    decoded = [decode_event_row(row) for row in _raw_rows(db)]

    assert decoded == _read(db, events_of_any_type())
    assert decoded[0].duration_ms == 250
    assert decoded[1].event_type == "retired_kind"


@pytest.mark.parametrize("payload", ["{not json", "[1, 2]", "3"])
def test_decode_event_row_names_a_row_whose_data_is_not_an_object(tmp_path, payload):
    db = _db(tmp_path, [{"event_type": _STARTED}, {"event_type": _STARTED, "data": payload}])
    row = _raw_rows(db)[1]

    with pytest.raises(MalformedEventRow) as excinfo:
        decode_event_row(row)

    assert "events row 2:" in str(excinfo.value)


# --- latest_event_per_task ----------------------------------------------------


_COMPLETED = EventType.task_completed


def test_latest_event_per_task_maps_each_task_to_its_newest_timestamp(tmp_path):
    db = _db(tmp_path, [
        {"event_type": _STARTED, "task_id": "1", "timestamp": "2026-03-01T10:00:00+00:00"},
        {"event_type": _STARTED, "task_id": "1", "timestamp": "2026-03-01T12:00:00+00:00"},
        {"event_type": _STARTED, "task_id": "2", "timestamp": "2026-03-01T11:00:00+00:00"},
        {"event_type": _END, "task_id": "3", "timestamp": "2026-03-01T13:00:00+00:00"},
    ])

    latest = _read(db, latest_event_per_task(_STARTED))

    assert dict(latest) == {
        "1": datetime(2026, 3, 1, 12, tzinfo=UTC),
        "2": datetime(2026, 3, 1, 11, tzinfo=UTC),
    }
    assert all(at.tzinfo is not None for at in latest.values())


def test_latest_event_per_task_honours_since(tmp_path):
    db = _db(tmp_path, [
        {"event_type": _STARTED, "task_id": "1", "timestamp": "2026-03-01T10:00:00+00:00"},
        {"event_type": _STARTED, "task_id": "2", "timestamp": "2026-03-01T12:00:00+00:00"},
    ])

    latest = _read(db, latest_event_per_task(
        _STARTED, since=datetime(2026, 3, 1, 12, tzinfo=UTC),
    ))

    assert dict(latest) == {"2": datetime(2026, 3, 1, 12, tzinfo=UTC)}


def test_latest_event_per_task_refuses_a_naive_since():
    naive = datetime(2026, 3, 1, 12, 0)

    with pytest.raises(ValueError) as excinfo:
        latest_event_per_task(_STARTED, since=naive)

    assert repr(naive) in str(excinfo.value)


def test_latest_event_per_task_with_an_outcome_keeps_only_matching_rows(tmp_path):
    """A row whose data is not valid JSON does not match and does not raise:
    the json_valid guard keeps one bad payload from failing the whole read."""
    db = _db(tmp_path, [
        {"event_type": _COMPLETED, "task_id": "1", "data": {"outcome": "done"},
         "timestamp": "2026-03-01T10:00:00+00:00"},
        {"event_type": _COMPLETED, "task_id": "1", "data": {"outcome": "blocked"},
         "timestamp": "2026-03-01T12:00:00+00:00"},
        {"event_type": _COMPLETED, "task_id": "2", "data": {"outcome": "blocked"}},
        {"event_type": _COMPLETED, "task_id": "3", "data": "{not json"},
        {"event_type": _COMPLETED, "task_id": "4", "data": {}},
    ])

    latest = _read(db, latest_event_per_task(_COMPLETED, outcome="done"))

    assert dict(latest) == {"1": datetime(2026, 3, 1, 10, tzinfo=UTC)}


def test_latest_event_per_task_drops_a_row_with_no_task(tmp_path):
    db = _db(tmp_path, [
        {"event_type": _STARTED, "task_id": None},
        {"event_type": _STARTED, "task_id": "7"},
    ])

    latest = _read(db, latest_event_per_task(_STARTED))

    assert set(latest) == {"7"}


def _untyped_latest(event_type):
    return latest_event_per_task(event_type)


def test_latest_event_per_task_refuses_a_plain_string_type_naming_it():
    with pytest.raises(TypeError) as excinfo:
        _untyped_latest("task_started")

    assert "'task_started'" in str(excinfo.value)


def test_latest_event_per_task_names_a_timestamp_that_is_not_iso(tmp_path):
    db = _db(tmp_path, [{"event_type": _STARTED, "task_id": "9", "timestamp": "yesterday"}])

    with pytest.raises(MalformedEventRow) as excinfo:
        read_runs_db(db, latest_event_per_task(_STARTED))

    assert "'yesterday'" in str(excinfo.value)
    assert "task 9" in str(excinfo.value)


def test_latest_event_per_task_names_a_timestamp_without_an_offset(tmp_path):
    """An aggregate cannot be judged row by row, so it takes parse_producer_timestamp's rule."""
    db = _db(tmp_path, [{"event_type": _STARTED, "task_id": "9", "timestamp": "2026-03-01T12:00:00"}])

    with pytest.raises(MalformedEventRow) as excinfo:
        read_runs_db(db, latest_event_per_task(_STARTED))

    assert "task 9" in str(excinfo.value)


# --- tasks_with_event ---------------------------------------------------------


def test_tasks_with_event_returns_the_distinct_task_ids(tmp_path):
    db = _db(tmp_path, [
        {"event_type": _STARTED, "task_id": "1"},
        {"event_type": _STARTED, "task_id": "1"},
        {"event_type": _STARTED, "task_id": "2"},
        {"event_type": _STARTED, "task_id": None},
        {"event_type": _END, "task_id": "3"},
    ])

    tasks = _read(db, tasks_with_event(_STARTED))

    assert tasks == frozenset({"1", "2"})
    assert isinstance(tasks, frozenset)


def _untyped_tasks_with(event_type):
    return tasks_with_event(event_type)


def test_tasks_with_event_refuses_a_plain_string_type_naming_it():
    with pytest.raises(TypeError) as excinfo:
        _untyped_tasks_with("task_started")

    assert "'task_started'" in str(excinfo.value)


# --- first_event_at -----------------------------------------------------------


def test_first_event_at_is_none_on_an_empty_table(tmp_path):
    db = _db(tmp_path, [])

    assert _read(db, first_event_at()) is None


def test_first_event_at_is_the_aware_earliest_timestamp_of_any_type(tmp_path):
    db = _db(tmp_path, [
        {"event_type": _STARTED, "timestamp": "2026-03-01T12:00:00+00:00"},
        {"event_type": "retired_kind", "timestamp": "2026-02-01T08:30:00+00:00"},
        {"event_type": _END, "timestamp": "2026-03-02T00:00:00+00:00"},
    ])

    first = _read(db, first_event_at())

    assert first == datetime(2026, 2, 1, 8, 30, tzinfo=UTC)
    assert first is not None and first.tzinfo is not None


# -- newest_events_per_type -------------------------------------------------


def test_newest_events_per_type_lists_the_newest_rows_of_each_type_in_id_order(tmp_path):
    types = [_STARTED, _END, _PHASE, _STARTED, _END, _PHASE, _STARTED, _END, _PHASE]
    db = _db(tmp_path, [{"event_type": t} for t in types])

    newest = _read(db, newest_events_per_type([_STARTED, _END, _PHASE], per_type=2))

    assert isinstance(newest, NewestEvents)
    assert [r.id for r in newest.rows] == [4, 5, 6, 7, 8, 9]
    assert all(isinstance(r, EventRow) for r in newest.rows)
    assert [r.event_type for r in newest.rows] == types[3:]


def test_newest_events_per_type_totals_every_requested_type_over_the_window(tmp_path):
    db = _db(tmp_path, [{"event_type": t} for t in (_STARTED, _STARTED, _STARTED, _END)])

    newest = _read(db, newest_events_per_type([_STARTED, _END, _PHASE], per_type=2))

    assert dict(newest.totals) == {_STARTED: 3, _END: 1, _PHASE: 0}
    assert [r.id for r in newest.rows] == [2, 3, 4]


def test_newest_events_per_type_window_is_half_open_and_bounds_rows_and_totals(tmp_path):
    stamps = [
        "2026-03-01T11:59:59+00:00",
        "2026-03-01T12:00:00+00:00",
        "2026-03-01T12:30:00+00:00",
        "2026-03-01T13:00:00+00:00",
    ]
    db = _db(tmp_path, [{"event_type": _STARTED, "timestamp": s} for s in stamps])
    since = datetime(2026, 3, 1, 12, tzinfo=UTC)

    newest = _read(db, newest_events_per_type(
        [_STARTED], per_type=5, since=since, until=since + timedelta(hours=1),
    ))

    assert [r.id for r in newest.rows] == [2, 3]
    assert dict(newest.totals) == {_STARTED: 2}


def test_newest_events_per_type_ignores_other_types(tmp_path):
    db = _db(tmp_path, [{"event_type": t} for t in (_PHASE, _STARTED, _PHASE)])

    newest = _read(db, newest_events_per_type([_STARTED], per_type=5))

    assert [r.id for r in newest.rows] == [2]
    assert dict(newest.totals) == {_STARTED: 1}


@pytest.mark.parametrize("per_type", [0, -3])
def test_newest_events_per_type_refuses_a_per_type_below_one_naming_it(per_type):
    with pytest.raises(ValueError) as excinfo:
        newest_events_per_type([_STARTED], per_type=per_type)

    assert str(per_type) in str(excinfo.value)


def test_newest_events_per_type_refuses_empty_types():
    with pytest.raises(ValueError):
        newest_events_per_type([], per_type=1)


def _untyped_newest(types):
    return newest_events_per_type(types, per_type=1)


def test_newest_events_per_type_refuses_a_plain_string_type_naming_it():
    with pytest.raises(TypeError) as excinfo:
        _untyped_newest([_STARTED, "task_started"])

    assert "'task_started'" in str(excinfo.value)


@pytest.mark.parametrize("bound", ["since", "until"])
def test_newest_events_per_type_refuses_a_naive_bound_naming_it(bound):
    naive = datetime(2026, 3, 1, 12, 0)

    with pytest.raises(ValueError) as excinfo:
        newest_events_per_type([_STARTED], per_type=1, **{bound: naive})

    assert repr(naive) in str(excinfo.value)


def test_newest_events_per_type_names_a_listed_row_whose_data_is_not_an_object(tmp_path):
    db = _db(tmp_path, [{"event_type": _STARTED}, {"event_type": _STARTED, "data": "[1]"}])

    with pytest.raises(MalformedEventRow) as excinfo:
        read_runs_db(db, newest_events_per_type([_STARTED], per_type=1))

    assert "events row 2:" in str(excinfo.value)


def test_newest_event_rows_per_task_keeps_each_tasks_newest_newest_first(tmp_path):
    from shared.runs_read.events import newest_event_rows_per_task

    base = datetime(2026, 3, 1, 12, tzinfo=UTC)
    rows = [
        {"event_type": _STARTED, "task_id": "A", "timestamp": (base + timedelta(minutes=1)).isoformat()},
        {"event_type": _STARTED, "task_id": "B", "timestamp": (base + timedelta(minutes=2)).isoformat()},
        {"event_type": _STARTED, "task_id": "A", "timestamp": (base + timedelta(minutes=3)).isoformat()},
        {"event_type": _END, "task_id": "A", "timestamp": (base + timedelta(minutes=4)).isoformat()},
        {"event_type": _STARTED, "task_id": "C", "timestamp": (base + timedelta(minutes=5)).isoformat()},
        {"event_type": _STARTED, "task_id": "A", "timestamp": (base - timedelta(minutes=1)).isoformat()},
    ]
    db = _db(tmp_path, rows)

    newest = _read(db, newest_event_rows_per_task(
        _STARTED, task_ids=["A", "B", "C"], since=base, limit=2,
    ))

    assert [(r.task_id, r.timestamp) for r in newest] == [
        ("C", base + timedelta(minutes=5)), ("A", base + timedelta(minutes=3)),
    ]
    only_b = _read(db, newest_event_rows_per_task(_STARTED, task_ids=["B"], since=base, limit=5))
    assert [r.task_id for r in only_b] == ["B"]
