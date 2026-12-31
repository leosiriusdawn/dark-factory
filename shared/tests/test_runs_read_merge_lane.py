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
    MergeVerifyActivity,
    MergeVerifyRow,
    TrainThroughputCounts,
    VerdictVoidRow,
    VerifyCancelRow,
    chain_telemetry_in_window,
    merge_attempts_in_window,
    merge_verify_activity_in_window,
    train_lifecycle_events,
    train_throughput_counts,
)
from shared.runs_read.query import Read, RunsQuery, read_runs_db
from shared.train_merged import TrainLandingKind, TrainMerged

pytestmark = pytest.mark.medium

_SINCE = datetime(2026, 3, 1, 12, tzinfo=UTC)
_ATTEMPT = EventType.merge_attempt
_VERIFY = EventType.merge_verify
_FINALIZED = EventType.merge_finalized
_OBSERVATION = EventType.merge_observation
_MERGED = EventType.train_merged


def _at(seconds: int) -> str:
    return (_SINCE + timedelta(seconds=seconds)).isoformat()


def _db(tmp_path: Path, events) -> Path:
    return write_runs_db_fixture(tmp_path / "runs.db", events=events)


def _union(*members: str) -> dict[str, object]:
    return TrainMerged("train-1", members, "a" * 40, TrainLandingKind.UNION).to_event_data()


def _attributed(member: str) -> dict[str, object]:
    return TrainMerged("train-1", (member,), "b" * 40, TrainLandingKind.ATTRIBUTED).to_event_data()


def _pre_8597_attributed() -> dict[str, object]:
    return {"train_id": "train-1", "verdict": "attributed", "merge_sha": "c" * 40}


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
        {"event_type": _MERGED, "timestamp": _at(0), "task_id": "3", "data": _union("1", "2", "3")},
        {"event_type": _MERGED, "timestamp": _at(1), "task_id": "4", "data": _union("4")},
        {"event_type": _MERGED, "timestamp": _at(2), "task_id": "5", "data": _attributed("5")},
        {"event_type": _MERGED, "timestamp": _at(2), "task_id": "6", "data": _pre_8597_attributed()},
        {"event_type": _ATTEMPT, "timestamp": _at(3), "data": {"outcome": "done"}},
        {"event_type": _ATTEMPT, "timestamp": _at(4), "data": {"outcome": "done", "train_id": "t1"}},
        {"event_type": _ATTEMPT, "timestamp": _at(5), "data": {"outcome": "done"}},
        {"event_type": _ATTEMPT, "timestamp": _at(6), "data": {"outcome": "cas_retry", "train_id": "t1"}},
        {"event_type": _ATTEMPT, "timestamp": _at(7), "data": {"outcome": "cas_retry", "train_id": "t2"}},
        {"event_type": _ATTEMPT, "timestamp": _at(8), "data": {"outcome": "cas_retry"}},
        {"event_type": _ATTEMPT, "timestamp": _at(9), "data": {"outcome": "conflict"}},
        {"event_type": _MERGED, "timestamp": _at(-5), "data": _union("9")},
    ])

    counts = _read(db, train_throughput_counts(since=_SINCE))

    assert counts == TrainThroughputCounts(
        trains_landed=2,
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
        {"event_type": _MERGED, "timestamp": _at(0), "data": _union("1")},
        {"event_type": _MERGED, "timestamp": _at(10), "data": _union("2")},
    ])

    counts = _read(db, train_throughput_counts(since=_SINCE, until=_SINCE + timedelta(seconds=10)))

    assert (counts.trains_landed, counts.tasks_landed_via_trains) == (1, 1)


@pytest.mark.parametrize("members", ["1,2", 2, None, {"a": 1}])
def test_a_train_merged_whose_members_are_not_a_list_names_the_row(tmp_path, members):
    db = _db(tmp_path, [
        {"event_type": _MERGED, "timestamp": _at(0), "data": _union("1")},
        {"event_type": _MERGED, "timestamp": _at(1), "data": {**_union("1"), "member_task_ids": members}},
    ])

    with pytest.raises(MalformedEventRow) as excinfo:
        read_runs_db(db, train_throughput_counts(since=_SINCE))

    assert "events row 2:" in str(excinfo.value)
    assert "member_task_ids" in str(excinfo.value)


@pytest.mark.parametrize(
    "defect",
    [{"verdict": "other"}, {"merge_commit_sha": None}],
    ids=["unknown_verdict", "no_merge_commit_sha"],
)
def test_a_train_merged_in_neither_landing_shape_names_the_row(tmp_path, defect):
    db = _db(tmp_path, [
        {"event_type": _MERGED, "timestamp": _at(0), "data": _union("1")},
        {"event_type": _MERGED, "timestamp": _at(1), "data": {**_union("1"), **defect}},
    ])

    with pytest.raises(MalformedEventRow) as excinfo:
        read_runs_db(db, train_throughput_counts(since=_SINCE))

    assert "events row 2:" in str(excinfo.value)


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


def _observation(*, reserved: int, built: int) -> dict:
    return {
        "rule_plan": {"members": ["mr-owner", "mr-next"]},
        "chain_build": {"reserved": reserved, "built": built, "truncated_reason": None},
    }


def test_chain_telemetry_in_window_reads_the_canary_rows_of_the_same_window(tmp_path):
    observations = [_observation(reserved=2, built=2), _observation(reserved=2, built=1)]
    attempts = [{"outcome": "main_health_red", "main_sha": "A"}]
    finalizeds = [{"state": "done", "landed_via_chain": 1, "merge_sha": "A", "source": "mcp"}]
    events = [{"event_type": _OBSERVATION, "timestamp": _at(i), "data": d} for i, d in enumerate(observations)]
    events += [{"event_type": _ATTEMPT, "timestamp": _at(10), "data": attempts[0]}]
    events += [{"event_type": _FINALIZED, "timestamp": _at(11), "data": finalizeds[0]}]
    events += [
        {"event_type": _OBSERVATION, "timestamp": _at(-1), "data": _observation(reserved=3, built=3)},
        {"event_type": _ATTEMPT, "timestamp": _at(100), "data": {"outcome": "main_health_red", "main_sha": "B"}},
    ]
    db = _db(tmp_path, events)

    telemetry = _read(db, chain_telemetry_in_window(
        since=_SINCE, until=_SINCE + timedelta(seconds=100),
    ))

    assert telemetry == summarize_chain_telemetry(
        [], finalizeds, merge_observation_data=observations, merge_attempt_data=attempts,
    )
    assert (telemetry.chain_share.eligible_dispatches, telemetry.chain_share.build_fallbacks) == (
        2, 1,
    )
    assert dict(telemetry.chain_landing_sources.by_source) == {"mcp": 1}
    attribution = telemetry.red_main_attribution
    assert (attribution.red_mains, attribution.chain_attributed) == (1, 1)


@pytest.mark.parametrize("data", [{}, {"outcome": None}, {"outcome": 3}])
def test_chain_telemetry_names_a_merge_attempt_with_no_outcome(tmp_path, data):
    db = _db(tmp_path, [
        {"event_type": _ATTEMPT, "timestamp": _at(0), "data": {"outcome": "main_health_red", "main_sha": "A"}},
        {"event_type": _ATTEMPT, "timestamp": _at(1), "data": data},
    ])

    with pytest.raises(MalformedEventRow) as excinfo:
        read_runs_db(db, chain_telemetry_in_window(since=_SINCE))

    assert "events row 2:" in str(excinfo.value)
    assert "outcome" in str(excinfo.value)


@pytest.mark.parametrize("payload", ["{not json", "[2, 3]"])
@pytest.mark.parametrize("event_type", [_VERIFY, _FINALIZED, _OBSERVATION, _ATTEMPT])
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
    lambda since: merge_verify_activity_in_window(since=since, per_type=5),
])
def test_every_constructor_refuses_a_naive_bound(build):
    with pytest.raises(ValueError):
        build(datetime(2026, 3, 1))


# --- merge_verify_activity_in_window ------------------------------------------

_CANCELLED = EventType.merge_verify_cancelled
_VOIDED = EventType.verdict_voided
_ALPHA_VERIFY = {
    "runner": "verify-a", "passed": False, "duration_ms": 600000,
    "runner_reason": "prefer_remote_free", "base_relation": "stacked",
    "chain_items": 3, "chain_task_ids": ["30", "10", "20"],
}
_PRE_ALPHA_VERIFY = {"runner": "local", "passed": True, "duration_ms": 900000}
_WELL_FORMED = {_VERIFY: _ALPHA_VERIFY, _CANCELLED: {"cause": "cascade"}, _VOIDED: {}}


def _activity(tmp_path: Path, events, *, per_type: int = 5) -> MergeVerifyActivity:
    return _read(_db(tmp_path, events), merge_verify_activity_in_window(
        since=_SINCE, per_type=per_type,
    ))


def _one_verify(tmp_path: Path, data) -> MergeVerifyRow:
    activity = _activity(tmp_path, [
        {"event_type": _VERIFY, "timestamp": _at(0), "task_id": "7", "data": data},
    ])
    (row,) = activity.verifies
    return row


def test_an_alpha_merge_verify_row_is_typed(tmp_path):
    row = _one_verify(tmp_path, _ALPHA_VERIFY)

    assert isinstance(row, MergeVerifyRow)
    assert (row.task_id, row.runner, row.passed, row.duration_ms) == ("7", "verify-a", False, 600000)
    assert (row.runner_reason, row.base_relation) == ("prefer_remote_free", "stacked")
    assert row.chain_items == 3
    assert row.chain_task_ids == ("30", "10", "20")
    assert row.deep is True
    assert row.timestamp == _SINCE and row.timestamp.tzinfo is not None


def test_a_pre_alpha_merge_verify_row_reads_its_absent_keys_as_none(tmp_path):
    row = _one_verify(tmp_path, _PRE_ALPHA_VERIFY)

    assert (row.runner, row.passed, row.duration_ms) == ("local", True, 900000)
    assert (row.runner_reason, row.base_relation, row.chain_items) == (None, None, None)
    assert (row.chain_task_ids, row.chain_id) == (None, None)
    assert row.deep is False


@pytest.mark.parametrize("chain_items", ["3", True, 0], ids=["str", "bool", "zero"])
def test_chain_items_follows_the_chain_telemetry_trust_guard(tmp_path, chain_items):
    row = _one_verify(tmp_path, {**_PRE_ALPHA_VERIFY, "chain_items": chain_items})

    assert row.chain_items is None
    assert row.deep is False


def test_chain_id_is_read_when_present(tmp_path):
    assert _one_verify(tmp_path, {**_ALPHA_VERIFY, "chain_id": "chain-9"}).chain_id == "chain-9"
    assert _one_verify(tmp_path / "absent", _ALPHA_VERIFY).chain_id is None


def test_a_merge_verify_cancelled_row_is_typed(tmp_path):
    activity = _activity(tmp_path, [
        {"event_type": _CANCELLED, "timestamp": _at(0), "task_id": "8", "data": {
            "cause": "cascade", "elapsed_ms": 120000, "fraction": 0.2,
            "host": "verify-a", "batch_size": 2,
        }},
        {"event_type": _CANCELLED, "timestamp": _at(1), "task_id": "9", "data": {
            "cause": "shutdown", "elapsed_ms": None, "fraction": None,
            "host": None, "batch_size": None,
        }},
        {"event_type": _CANCELLED, "timestamp": _at(2), "task_id": "9", "data": {
            "cause": "abandoned", "elapsed_ms": 5, "fraction": 1, "host": "h",
        }},
    ])

    integral, empty, full = activity.cancels
    assert isinstance(full, VerifyCancelRow)
    assert (full.task_id, full.cause, full.elapsed_ms, full.fraction, full.host) == (
        "8", "cascade", 120000, 0.2, "verify-a",
    )
    assert (empty.cause, empty.elapsed_ms, empty.fraction, empty.host) == ("shutdown", None, None, None)
    assert integral.fraction == 1.0 and type(integral.fraction) is float


def test_a_verdict_voided_row_is_typed(tmp_path):
    activity = _activity(tmp_path, [
        {"event_type": _VOIDED, "timestamp": _at(0), "task_id": "5", "data": {
            "dead_link": "a" * 40, "reason": "chain_dead", "point": "dispatch",
            "item_commit": "b" * 40, "killer": {"site": "head_failed", "task_id": "4"},
            "verify_elapsed_ms": 4000, "chain_id": "chain-1",
        }},
        {"event_type": _VOIDED, "timestamp": _at(1), "task_id": "6", "data": {
            "dead_link": "a" * 40, "reason": "chain_dead", "point": "adoption",
            "item_commit": "c" * 40, "killer": None,
        }},
        {"event_type": _VOIDED, "timestamp": _at(2), "task_id": "6", "data": {
            "dead_link": "a" * 40,
        }},
    ])

    pre_alpha, no_killer, full = activity.voids
    assert isinstance(full, VerdictVoidRow)
    assert (full.task_id, full.item_commit, full.killer_site) == ("5", "b" * 40, "head_failed")
    assert (full.verify_elapsed_ms, full.chain_id) == (4000, "chain-1")
    assert (no_killer.item_commit, no_killer.killer_site) == ("c" * 40, None)
    assert (no_killer.verify_elapsed_ms, no_killer.chain_id) == (None, None)
    assert (pre_alpha.item_commit, pre_alpha.killer_site) == (None, None)


def test_per_type_caps_each_tuple_newest_first_and_totals_count_the_window(tmp_path):
    events = [
        {"event_type": _VERIFY, "timestamp": _at(i), "task_id": str(i), "data": _PRE_ALPHA_VERIFY}
        for i in range(4)
    ] + [
        {"event_type": _CANCELLED, "timestamp": _at(10 + i), "task_id": str(i),
         "data": {"cause": "cascade"}}
        for i in range(3)
    ] + [
        {"event_type": _VOIDED, "timestamp": _at(20), "task_id": "1", "data": {}},
        {"event_type": _VERIFY, "timestamp": _at(-1), "task_id": "old", "data": _PRE_ALPHA_VERIFY},
    ]

    activity = _activity(tmp_path, events, per_type=2)

    assert [r.task_id for r in activity.verifies] == ["3", "2"]
    assert [r.task_id for r in activity.cancels] == ["2", "1"]
    assert [r.task_id for r in activity.voids] == ["1"]
    assert (activity.verify_total, activity.cancel_total, activity.void_total) == (4, 3, 1)


def test_an_empty_activity_is_the_no_data_value(tmp_path):
    empty = MergeVerifyActivity()

    assert (empty.verifies, empty.cancels, empty.voids) == ((), (), ())
    assert (empty.verify_total, empty.cancel_total, empty.void_total) == (0, 0, 0)
    assert _activity(tmp_path, []) == empty


@pytest.mark.parametrize(("event_type", "data", "key"), [
    (_VERIFY, {**_ALPHA_VERIFY, "runner_reason": 7}, "runner_reason"),
    (_VERIFY, {**_ALPHA_VERIFY, "passed": "yes"}, "passed"),
    (_VERIFY, {**_ALPHA_VERIFY, "duration_ms": True}, "duration_ms"),
    (_VERIFY, {**_ALPHA_VERIFY, "chain_task_ids": "30,10"}, "chain_task_ids"),
    (_VERIFY, {**_ALPHA_VERIFY, "chain_task_ids": ["30", 10]}, "chain_task_ids"),
    (_VOIDED, {"item_commit": "b" * 40, "killer": "head_failed"}, "killer"),
    (_CANCELLED, {"elapsed_ms": 5}, "cause"),
], ids=[
    "runner_reason-int", "passed-str", "duration-bool", "members-str", "members-int",
    "killer-str", "cancel-without-cause",
])
def test_a_row_the_producer_could_not_have_written_names_the_row_and_key(
    tmp_path, event_type, data, key,
):
    db = _db(tmp_path, [
        {"event_type": event_type, "timestamp": _at(0), "data": _WELL_FORMED[event_type]},
        {"event_type": event_type, "timestamp": _at(1), "data": data},
    ])

    with pytest.raises(MalformedEventRow) as excinfo:
        read_runs_db(db, merge_verify_activity_in_window(since=_SINCE, per_type=5))

    assert "events row 2:" in str(excinfo.value)
    assert key in str(excinfo.value)


def test_a_merge_verify_whose_timestamp_carries_no_offset_names_the_row(tmp_path):
    db = _db(tmp_path, [
        {"event_type": _VERIFY, "timestamp": _at(0), "data": _ALPHA_VERIFY},
        {"event_type": _VERIFY, "timestamp": "2026-03-02T12:00:00", "data": _ALPHA_VERIFY},
    ])

    with pytest.raises(MalformedEventRow) as excinfo:
        read_runs_db(db, merge_verify_activity_in_window(since=_SINCE, per_type=5))

    assert "events row 2:" in str(excinfo.value)
    assert "'2026-03-02T12:00:00'" in str(excinfo.value)
