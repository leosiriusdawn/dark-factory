"""Tests for shared/src/shared/runs_read/merge_lane.py (S22 theta, contract C5).

The merge-lane constructors compose over
shared/src/shared/runs_read/events.py::events_of_types, so their window, type
and row rules are events.py's. Each DB here is written with
write_runs_db_fixture and read through read_runs_db.
"""
from __future__ import annotations

import dataclasses
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest

from shared.chain_telemetry import ChainTelemetry, summarize_chain_telemetry
from shared.merge_outcomes import OutcomeKind
from shared.run_events import EventType
from shared.runs_read.events import EventRow, MalformedEventRow
from shared.runs_read.fixture import write_runs_db_fixture
from shared.runs_read.merge_lane import (
    TRAIN_LIFECYCLE,
    MergeAttemptRow,
    TrainThroughputCounts,
    chain_telemetry_in_window,
    merge_attempts_in_window,
    train_lifecycle_events,
    train_throughput_counts,
)
from shared.runs_read.query import Read, RunsQuery, read_runs_db

pytestmark = pytest.mark.medium

_SINCE = datetime(2026, 3, 1, 12, tzinfo=UTC)
_ATTEMPT = EventType.merge_attempt
_VERIFY = EventType.merge_verify
_FINALIZED = EventType.merge_finalized
_MERGED = EventType.train_merged


def _at(seconds: int) -> str:
    return (_SINCE + timedelta(seconds=seconds)).isoformat()


def _db(tmp_path: Path, events) -> Path:
    return write_runs_db_fixture(tmp_path / "runs.db", events=events)


def _read(db: Path, query: RunsQuery):
    result = read_runs_db(db, query)
    assert isinstance(result, Read), result
    return result.value


# --- TRAIN_LIFECYCLE ----------------------------------------------------------


def test_train_lifecycle_is_the_four_train_event_types_in_order():
    assert (
        EventType.train_started,
        EventType.train_member_deferred,
        EventType.train_merged,
        EventType.train_derailed,
    ) == TRAIN_LIFECYCLE


# --- merge_attempts_in_window -------------------------------------------------


def test_merge_attempts_in_window_reads_only_merge_attempts_in_the_half_open_window(tmp_path):
    db = _db(tmp_path, [
        {"event_type": _ATTEMPT, "timestamp": _at(-1), "data": {"outcome": "done"}},
        {"event_type": _ATTEMPT, "timestamp": _at(0), "data": {"outcome": "done"}},
        {"event_type": _VERIFY, "timestamp": _at(1), "data": {"passed": True}},
        {"event_type": _ATTEMPT, "timestamp": _at(5), "data": {"outcome": "conflict"}},
        {"event_type": _ATTEMPT, "timestamp": _at(10), "data": {"outcome": "done"}},
    ])

    rows = _read(db, merge_attempts_in_window(
        since=_SINCE, until=_SINCE + timedelta(seconds=10),
    ))

    assert [r.id for r in rows] == [2, 4]
    assert all(isinstance(r, MergeAttemptRow) for r in rows)


def test_merge_attempts_in_window_without_until_is_open_ended(tmp_path):
    db = _db(tmp_path, [
        {"event_type": _ATTEMPT, "timestamp": _at(0), "data": {"outcome": "done"}},
        {"event_type": _ATTEMPT, "timestamp": _at(9999), "data": {"outcome": "done"}},
    ])

    rows = _read(db, merge_attempts_in_window(since=_SINCE))

    assert [r.id for r in rows] == [1, 2]


def test_a_merge_attempt_row_is_typed(tmp_path):
    db = _db(tmp_path, [{
        "event_type": _ATTEMPT,
        "timestamp": _at(3),
        "run_id": "run-7",
        "task_id": "42",
        "duration_ms": 1200,
        "data": {"outcome": "cas_retry", "train_id": "train-9"},
    }])

    (row,) = _read(db, merge_attempts_in_window(since=_SINCE))

    assert row == MergeAttemptRow(
        id=1,
        timestamp=_SINCE + timedelta(seconds=3),
        run_id="run-7",
        task_id="42",
        outcome=OutcomeKind.cas_retry,
        train_id="train-9",
        duration_ms=1200,
    )
    assert row.outcome is OutcomeKind.cas_retry
    assert row.timestamp.tzinfo is not None
    pytest.raises(dataclasses.FrozenInstanceError, setattr, row, "outcome", "done")


def test_a_solo_merge_attempt_has_no_train_id(tmp_path):
    db = _db(tmp_path, [
        {"event_type": _ATTEMPT, "data": {"outcome": "done"}},
        {"event_type": _ATTEMPT, "data": {"outcome": "done", "train_id": None}},
    ])

    rows = _read(db, merge_attempts_in_window(since=datetime(2000, 1, 1, tzinfo=UTC)))

    assert [r.train_id for r in rows] == [None, None]
    assert [r.duration_ms for r in rows] == [None, None]


def test_a_retired_outcome_stays_the_stored_string(tmp_path):
    db = _db(tmp_path, [{"event_type": _ATTEMPT, "timestamp": _at(0), "data": {"outcome": "superseded"}}])

    (row,) = _read(db, merge_attempts_in_window(since=_SINCE))

    assert row.outcome == "superseded"
    assert type(row.outcome) is str


@pytest.mark.parametrize("data", [{}, {"outcome": None}, {"outcome": 3}])
def test_a_merge_attempt_with_no_outcome_names_the_row(tmp_path, data):
    db = _db(tmp_path, [
        {"event_type": _ATTEMPT, "timestamp": _at(0), "data": {"outcome": "done"}},
        {"event_type": _ATTEMPT, "timestamp": _at(1), "data": data},
    ])

    with pytest.raises(MalformedEventRow) as excinfo:
        read_runs_db(db, merge_attempts_in_window(since=_SINCE))

    assert "events row 2:" in str(excinfo.value)
    assert "outcome" in str(excinfo.value)


@pytest.mark.parametrize("payload", ["{not json", "[1]"])
def test_a_merge_attempt_whose_data_is_not_an_object_names_the_row(tmp_path, payload):
    db = _db(tmp_path, [{"event_type": _ATTEMPT, "timestamp": _at(0), "data": payload}])

    with pytest.raises(MalformedEventRow) as excinfo:
        read_runs_db(db, merge_attempts_in_window(since=_SINCE))

    assert "events row 1:" in str(excinfo.value)


def test_a_merge_attempt_whose_timestamp_carries_no_offset_names_the_row(tmp_path):
    """A merge attempt's instant is compared with aware bounds, so a naive one is refused."""
    db = _db(tmp_path, [
        {"event_type": _ATTEMPT, "timestamp": _at(0), "data": {"outcome": "done"}},
        {"event_type": _ATTEMPT, "timestamp": "2026-03-02T12:00:00", "data": {"outcome": "done"}},
    ])

    with pytest.raises(MalformedEventRow) as excinfo:
        read_runs_db(db, merge_attempts_in_window(since=_SINCE))

    assert "events row 2:" in str(excinfo.value)
    assert "'2026-03-02T12:00:00'" in str(excinfo.value)


def test_merge_attempts_in_window_refuses_a_naive_since():
    naive = datetime(2026, 3, 1, 12)

    with pytest.raises(ValueError) as excinfo:
        merge_attempts_in_window(since=naive)

    assert repr(naive) in str(excinfo.value)


# --- train_lifecycle_events ---------------------------------------------------


def test_train_lifecycle_events_are_the_train_rows_newest_first_capped(tmp_path):
    db = _db(tmp_path, [
        {"event_type": EventType.train_started, "timestamp": _at(0), "data": {"train_id": "t"}},
        {"event_type": _ATTEMPT, "timestamp": _at(1), "data": {"outcome": "done"}},
        {"event_type": EventType.train_member_deferred, "timestamp": _at(2)},
        {"event_type": EventType.train_coalesced, "timestamp": _at(3)},
        {"event_type": _MERGED, "timestamp": _at(4), "data": {"member_task_ids": ["1"]}},
        {"event_type": EventType.train_derailed, "timestamp": _at(5)},
    ])

    every = _read(db, train_lifecycle_events(since=_SINCE))
    capped = _read(db, train_lifecycle_events(since=_SINCE, limit=2))

    assert [r.id for r in every] == [6, 5, 3, 1]
    assert all(isinstance(r, EventRow) for r in every)
    assert [r.event_type for r in capped] == [EventType.train_derailed, _MERGED]


def test_train_lifecycle_events_honour_the_window(tmp_path):
    db = _db(tmp_path, [
        {"event_type": _MERGED, "timestamp": _at(-1)},
        {"event_type": _MERGED, "timestamp": _at(0)},
        {"event_type": _MERGED, "timestamp": _at(10)},
    ])

    rows = _read(db, train_lifecycle_events(since=_SINCE, until=_SINCE + timedelta(seconds=10)))

    assert [r.id for r in rows] == [2]


# --- train_throughput_counts --------------------------------------------------


def test_train_throughput_counts_count_trains_members_solo_landings_and_retries(tmp_path):
    db = _db(tmp_path, [
        {"event_type": _MERGED, "timestamp": _at(0), "data": {"member_task_ids": ["1", "2", "3"]}},
        {"event_type": _MERGED, "timestamp": _at(1), "data": {"member_task_ids": ["4"]}},
        {"event_type": _MERGED, "timestamp": _at(2), "data": {"verdict": "attributed"}},
        {"event_type": _ATTEMPT, "timestamp": _at(3), "data": {"outcome": "done"}},
        {"event_type": _ATTEMPT, "timestamp": _at(4), "data": {"outcome": "done", "train_id": "t1"}},
        {"event_type": _ATTEMPT, "timestamp": _at(5), "data": {"outcome": "done"}},
        {"event_type": _ATTEMPT, "timestamp": _at(6), "data": {"outcome": "cas_retry", "train_id": "t1"}},
        {"event_type": _ATTEMPT, "timestamp": _at(7), "data": {"outcome": "cas_retry", "train_id": "t2"}},
        {"event_type": _ATTEMPT, "timestamp": _at(8), "data": {"outcome": "cas_retry"}},
        {"event_type": _ATTEMPT, "timestamp": _at(9), "data": {"outcome": "conflict"}},
        {"event_type": _MERGED, "timestamp": _at(-5), "data": {"member_task_ids": ["9"]}},
    ])

    counts = _read(db, train_throughput_counts(since=_SINCE))

    assert counts == TrainThroughputCounts(
        trains_landed=3,
        tasks_landed_via_trains=4,
        solo_done=2,
        train_cas_retries=2,
        solo_cas_retries=1,
    )


def test_train_throughput_counts_of_an_empty_window_are_zeros(tmp_path):
    db = _db(tmp_path, [])

    assert _read(db, train_throughput_counts(since=_SINCE)) == TrainThroughputCounts(0, 0, 0, 0, 0)


def test_train_throughput_counts_honour_until(tmp_path):
    db = _db(tmp_path, [
        {"event_type": _MERGED, "timestamp": _at(0), "data": {"member_task_ids": ["1"]}},
        {"event_type": _MERGED, "timestamp": _at(10), "data": {"member_task_ids": ["2"]}},
    ])

    counts = _read(db, train_throughput_counts(since=_SINCE, until=_SINCE + timedelta(seconds=10)))

    assert (counts.trains_landed, counts.tasks_landed_via_trains) == (1, 1)


@pytest.mark.parametrize("members", ["1,2", 2, None, {"a": 1}])
def test_a_train_merged_whose_members_are_not_a_list_names_the_row(tmp_path, members):
    db = _db(tmp_path, [
        {"event_type": _MERGED, "timestamp": _at(0), "data": {"member_task_ids": ["1"]}},
        {"event_type": _MERGED, "timestamp": _at(1), "data": {"member_task_ids": members}},
    ])

    with pytest.raises(MalformedEventRow) as excinfo:
        read_runs_db(db, train_throughput_counts(since=_SINCE))

    assert "events row 2:" in str(excinfo.value)
    assert "member_task_ids" in str(excinfo.value)


def test_train_throughput_counts_name_a_merge_attempt_with_no_outcome(tmp_path):
    db = _db(tmp_path, [{"event_type": _ATTEMPT, "timestamp": _at(0), "data": {"train_id": "t"}}])

    with pytest.raises(MalformedEventRow) as excinfo:
        read_runs_db(db, train_throughput_counts(since=_SINCE))

    assert "events row 1:" in str(excinfo.value)


# --- chain_telemetry_in_window ------------------------------------------------


_VERIFIES = [
    {"chain_items": 4, "passed": True},
    {"chain_items": 2, "passed": False},
    {"chain_items": 1, "passed": True},
    {"depth": 3, "passed": True},
]
_FINALIZEDS = [{"state": "done", "landed_via_chain": 1} for _ in range(3)]


def test_chain_telemetry_in_window_summarises_the_windows_payloads_in_id_order(tmp_path):
    events = [{"event_type": _VERIFY, "timestamp": _at(i), "data": d} for i, d in enumerate(_VERIFIES)]
    events += [{"event_type": _FINALIZED, "timestamp": _at(10 + i), "data": d} for i, d in enumerate(_FINALIZEDS)]
    events += [
        {"event_type": _VERIFY, "timestamp": _at(-1), "data": {"chain_items": 3, "passed": False}},
        {"event_type": _FINALIZED, "timestamp": _at(100), "data": {"landed_via_chain": 1}},
        {"event_type": _ATTEMPT, "timestamp": _at(5), "data": {"outcome": "done"}},
    ]
    db = _db(tmp_path, events)

    telemetry = _read(db, chain_telemetry_in_window(
        since=_SINCE, until=_SINCE + timedelta(seconds=100),
    ))

    assert telemetry == summarize_chain_telemetry(_VERIFIES, _FINALIZEDS)
    assert telemetry.deep_verifies == 2
    assert telemetry.items_landed_via_chain == 3


def test_chain_telemetry_of_an_empty_window_is_the_no_data_value(tmp_path):
    db = _db(tmp_path, [])

    assert _read(db, chain_telemetry_in_window(since=_SINCE)) == ChainTelemetry()


@pytest.mark.parametrize("payload", ["{not json", "[2, 3]"])
@pytest.mark.parametrize("event_type", [_VERIFY, _FINALIZED])
def test_chain_telemetry_names_a_row_whose_data_is_not_a_json_object(tmp_path, payload, event_type):
    db = _db(tmp_path, [
        {"event_type": _VERIFY, "timestamp": _at(0), "data": {"chain_items": 2, "passed": True}},
        {"event_type": event_type, "timestamp": _at(1), "data": payload},
    ])

    with pytest.raises(MalformedEventRow) as excinfo:
        read_runs_db(db, chain_telemetry_in_window(since=_SINCE))

    assert "events row 2:" in str(excinfo.value)


@pytest.mark.parametrize("build", [
    lambda since: merge_attempts_in_window(since=since),
    lambda since: train_lifecycle_events(since=since),
    lambda since: train_throughput_counts(since=since),
    lambda since: chain_telemetry_in_window(since=since),
])
def test_every_constructor_refuses_a_naive_bound(build):
    with pytest.raises(ValueError):
        build(datetime(2026, 3, 1))
