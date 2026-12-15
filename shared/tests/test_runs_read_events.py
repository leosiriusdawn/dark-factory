"""Tests for shared/src/shared/runs_read/events.py (S22 beta, contract C5).

events_of_types builds a RunsQuery over runs.db's events table; each DB here
is written with write_runs_db_fixture and read through read_runs_db.
"""
from __future__ import annotations

from collections.abc import MutableMapping
from datetime import UTC, datetime, timedelta, timezone
from pathlib import Path

import pytest

from shared.run_events import EventType
from shared.runs_read.events import EventRow, events_of_types
from shared.runs_read.fixture import write_runs_db_fixture
from shared.runs_read.query import Read, RunsQuery, read_runs_db

pytestmark = pytest.mark.medium

_STARTED = EventType.task_started
_END = EventType.invocation_end
_PHASE = EventType.phase_enter


def _read(db: Path, query) -> list[EventRow]:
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


def test_a_retired_event_type_stays_a_plain_string(tmp_path):
    """events_of_types only selects members, so a retired type reaches the
    decode only through another query sharing it; read every row with it."""
    db = _db(tmp_path, [{"event_type": _STARTED}, {"event_type": "retired_kind"}])
    every_row = RunsQuery(
        sql="SELECT id, timestamp, run_id, task_id, event_type, data FROM events ORDER BY id",
        params=(),
        decode=events_of_types([_STARTED]).decode,
    )

    rows = _read(db, every_row)

    assert [r.event_type for r in rows] == [_STARTED, "retired_kind"]
    assert type(rows[1].event_type) is str


@pytest.mark.parametrize("payload", [None, "{}"])
def test_an_empty_payload_is_an_empty_mapping(tmp_path, payload):
    db = _db(tmp_path, [{"event_type": _STARTED, "data": payload}])

    (row,) = _read(db, events_of_types([_STARTED]))

    assert dict(row.data) == {}


def test_a_payload_that_is_not_an_object_names_the_row(tmp_path):
    db = _db(tmp_path, [{"event_type": _STARTED, "data": "[1, 2]"}])

    with pytest.raises(ValueError) as excinfo:
        read_runs_db(db, events_of_types([_STARTED]))

    assert "events row 1:" in str(excinfo.value)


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
