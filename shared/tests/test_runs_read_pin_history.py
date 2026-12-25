"""Tests for shared/src/shared/runs_read/pin_history.py: the pin journal's projection, read back."""
from __future__ import annotations

from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import TypeVar

import pytest

from shared.pin_vocab import (
    DispatchCohort,
    JournalEntry,
    OverrideSource,
    PinActor,
    PinCheckpoint,
    PinMember,
    PinState,
    PinTransitionKind,
    PinTransitionReason,
    transition_rows,
)
from shared.run_events import EventType, IdempotentEvent
from shared.runs_read.events import MalformedEventRow
from shared.runs_read.fixture import write_runs_db_fixture
from shared.runs_read.pin_history import (
    latest_pin_blocked_by_task,
    pin_coverage_checkpoint,
    pin_dispatch_cohorts_in_window,
    pin_transitions_in_window,
)
from shared.runs_read.query import Read, RunsQuery, read_runs_db

T = TypeVar("T")

_T0 = datetime(2026, 12, 1, 12, 0, tzinfo=UTC)
_OP = OverrideSource.OPERATOR


def _row(event: IdempotentEvent) -> dict[str, object]:
    """An events row spelled as EventStore.emit_idempotent writes it."""
    return {
        "event_type": event.event_type,
        "timestamp": event.timestamp.isoformat(),
        "task_id": event.task_id,
        "data": dict(event.data),
    }


def _pin(task_id: str, order: int, seq: int, at: datetime) -> IdempotentEvent:
    (transition,) = transition_rows(
        {}, {task_id: PinState(_OP, True, order)}, project_root="/p",
        reason=PinTransitionReason.OPERATOR_SET, actor=PinActor.FUSED_MEMORY, effective_at=at,
    )
    return JournalEntry(seq=seq, transition=transition).to_event()


def _read(db: Path, query: RunsQuery[T]) -> T:
    result = read_runs_db(db, query)
    assert isinstance(result, Read), result
    return result.value


class TestPinTransitionsInWindow:
    def test_window_order_limit_and_typed_fields(self, tmp_path: Path) -> None:
        events = [_pin(tid, i + 1, i + 1, _T0 + timedelta(minutes=i)) for i, tid in enumerate("ABCD")]
        db = write_runs_db_fixture(tmp_path / "runs.db", events=[_row(e) for e in events])

        rows = _read(db, pin_transitions_in_window(
            since=_T0 + timedelta(minutes=1), until=_T0 + timedelta(minutes=3), limit=10,
        ))

        assert [r.task_id for r in rows] == ["B", "C"]
        first = rows[0]
        assert first.seq == 2
        assert first.mutation_id == events[1].data["mutation_id"]
        assert first.timestamp == _T0 + timedelta(minutes=1)
        assert first.transition.kind is PinTransitionKind.PINNED
        assert first.source is _OP
        assert first.transition.reason is PinTransitionReason.OPERATOR_SET

        capped = _read(db, pin_transitions_in_window(since=_T0, until=_T0 + timedelta(hours=1), limit=3))
        assert [r.task_id for r in capped] == ["A", "B", "C"]

    def test_legacy_rows_decode_unknown(self, tmp_path: Path) -> None:
        db = write_runs_db_fixture(tmp_path / "runs.db", events=[
            {"event_type": EventType.task_pinned, "task_id": "A", "data": {"pin_order": 3},
             "timestamp": _T0.isoformat()},
            {"event_type": EventType.pin_queue_reordered, "task_id": None,
             "data": {"new_order": ["B", "A"]}, "timestamp": (_T0 + timedelta(seconds=1)).isoformat()},
        ])

        pinned, reordered = _read(db, pin_transitions_in_window(
            since=_T0, until=_T0 + timedelta(hours=1), limit=10,
        ))

        assert (pinned.source, pinned.transition.reason, pinned.mutation_id) == ("unknown", "unknown", None)
        assert pinned.transition.after_order == 3
        assert reordered.task_id is None
        assert reordered.transition.legacy_new_order == ("B", "A")

    def test_naive_bounds_raise(self) -> None:
        with pytest.raises(ValueError, match="since"):
            pin_transitions_in_window(since=datetime(2026, 1, 1), until=_T0, limit=1)

    def test_a_non_object_payload_raises_naming_the_row(self, tmp_path: Path) -> None:
        db = write_runs_db_fixture(tmp_path / "runs.db", events=[
            {"id": 7, "event_type": EventType.task_pinned, "data": "[1]", "timestamp": _T0.isoformat()},
        ])
        with pytest.raises(MalformedEventRow, match="events row 7"):
            read_runs_db(db, pin_transitions_in_window(since=_T0, until=_T0 + timedelta(hours=1), limit=1))

    def test_an_unrecognised_v2_kind_raises_naming_the_row_and_the_key(self, tmp_path: Path) -> None:
        pin = _pin("A", 1, 1, _T0)
        row = {**_row(pin), "id": 7, "data": {**pin.data, "kind": "future_kind"}}
        db = write_runs_db_fixture(tmp_path / "runs.db", events=[row])
        with pytest.raises(MalformedEventRow, match=r"events row 7 \(task_pinned\).*future_kind"):
            read_runs_db(db, pin_transitions_in_window(since=_T0, until=_T0 + timedelta(hours=1), limit=1))

    def test_a_pre_v2_owner_change_raises_naming_the_row(self, tmp_path: Path) -> None:
        db = write_runs_db_fixture(tmp_path / "runs.db", events=[{
            "id": 8, "event_type": EventType.pin_owner_changed, "task_id": "A",
            "timestamp": _T0.isoformat(), "data": {"pin_order": 1},
        }])
        with pytest.raises(MalformedEventRow, match=r"events row 8 \(pin_owner_changed\).*legacy"):
            read_runs_db(db, pin_transitions_in_window(since=_T0, until=_T0 + timedelta(hours=1), limit=1))


class TestPinDispatchCohortsInWindow:
    def test_typed_rows_and_an_unrecognised_source(self, tmp_path: Path) -> None:
        known = DispatchCohort("/p", "A", _T0, OverrideSource.STARVATION_WATCHDOG, 2).to_event()
        odd = DispatchCohort("/p", "B", _T0 + timedelta(minutes=1), _OP, 1).to_event()
        odd_row = _row(odd)
        odd_row["data"] = {**odd.data, "source": "future_owner"}
        db = write_runs_db_fixture(tmp_path / "runs.db", events=[_row(known), odd_row])

        rows = _read(db, pin_dispatch_cohorts_in_window(since=_T0, until=_T0 + timedelta(hours=1), limit=10))

        assert [r.cohort for r in rows] == [
            DispatchCohort("/p", "A", _T0, OverrideSource.STARVATION_WATCHDOG, 2),
            DispatchCohort("/p", "B", _T0 + timedelta(minutes=1), "unknown", 1),
        ]
        assert rows[0].mutation_id == known.data["mutation_id"]

    def test_a_missing_key_raises_naming_the_row_and_the_key(self, tmp_path: Path) -> None:
        event = DispatchCohort("/p", "A", _T0, _OP, 1).to_event()
        data = {k: v for k, v in event.data.items() if k != "dispatched_at"}
        cohort = {**_row(event), "id": 9, "data": data}
        db = write_runs_db_fixture(tmp_path / "runs.db", events=[cohort])
        with pytest.raises(MalformedEventRow, match=r"events row 9 \(pin_dispatch_cohort\).*'dispatched_at'"):
            read_runs_db(db, pin_dispatch_cohorts_in_window(since=_T0, until=_T0 + timedelta(hours=1), limit=1))


def _blocked(task_id: str, order: int, at: datetime) -> dict[str, object]:
    return {
        "event_type": EventType.pin_blocked, "task_id": task_id, "timestamp": at.isoformat(),
        "data": {
            "task_id": task_id, "pin_order": order, "head": order == 1,
            "blockers": [{"module": "m/src", "owner": "X", "kind": "held"}],
        },
    }


class TestLatestPinBlockedByTask:
    def test_only_the_newest_row_per_requested_task(self, tmp_path: Path) -> None:
        rows = [_blocked("A", 1, _T0)]
        rows += [_blocked("B", 2, _T0 + timedelta(minutes=i)) for i in range(1, 6)]
        rows += [_blocked("C", 3, _T0 + timedelta(minutes=9))]
        db = write_runs_db_fixture(tmp_path / "runs.db", events=rows)

        latest = _read(db, latest_pin_blocked_by_task(["A", "B"], since=_T0, limit=2))

        assert set(latest) == {"A", "B"}
        assert latest["B"].timestamp == _T0 + timedelta(minutes=5)
        assert (latest["A"].pin_order, latest["A"].head) == (1, True)
        (blocker,) = latest["A"].blockers
        assert (blocker.module, blocker.owner, blocker.kind) == ("m/src", "X", "held")


class TestPinCoverageCheckpoint:
    def test_newest_checkpoint_at_or_before(self, tmp_path: Path) -> None:
        older = PinCheckpoint("/p", 3, _T0, (PinMember("A", _OP, 1),))
        newer = PinCheckpoint("/p", 9, _T0 + timedelta(hours=1), ())
        later = PinCheckpoint("/p", 12, _T0 + timedelta(hours=3), ())
        db = write_runs_db_fixture(tmp_path / "runs.db", events=[
            _row(c.to_event()) for c in (older, newer, later)
        ])

        at_newer = _read(db, pin_coverage_checkpoint(as_of=_T0 + timedelta(hours=1)))
        assert at_newer is not None and at_newer.checkpoint == newer
        between = _read(db, pin_coverage_checkpoint(as_of=_T0 + timedelta(minutes=30)))
        assert between is not None and between.checkpoint == older
        assert between.checkpoint.members == (PinMember("A", _OP, 1),)

    def test_none_before_the_first(self, tmp_path: Path) -> None:
        db = write_runs_db_fixture(tmp_path / "runs.db", events=[
            _row(PinCheckpoint("/p", 3, _T0, ()).to_event()),
        ])
        assert _read(db, pin_coverage_checkpoint(as_of=_T0 - timedelta(seconds=1))) is None

    def test_a_missing_key_raises_naming_the_row_and_the_key(self, tmp_path: Path) -> None:
        event = PinCheckpoint("/p", 3, _T0, ()).to_event()
        data = {k: v for k, v in event.data.items() if k != "synced_seq"}
        checkpoint = {**_row(event), "id": 11, "data": data}
        db = write_runs_db_fixture(tmp_path / "runs.db", events=[checkpoint])
        with pytest.raises(MalformedEventRow, match=r"events row 11 \(pin_journal_checkpoint\).*'synced_seq'"):
            read_runs_db(db, pin_coverage_checkpoint(as_of=_T0))
