"""The resume record: one durable row per task that holds files through a workflow.

Contract: plans/resume-interrupted-tasks-prd.md sections 5.1 and 7.  Every
scene reads rows back only through ``take_rows_for_restart`` on a FRESH
``ResumeRecord`` over the same file, so each read is also a restart through the
public seam (INV-15 disposition (a): restored from the named store).
"""

from __future__ import annotations

import logging
import sqlite3
from dataclasses import replace
from datetime import UTC, datetime, timedelta, timezone
from pathlib import Path

import pytest
from shared.project_layout import resume_record_db

from orchestrator.config import OrchestratorConfig
from orchestrator.resume_record import (
    SCHEMA_VERSION,
    ResumeRecord,
    ResumeRow,
    ResumeRowUnreadable,
)

pytestmark = [pytest.mark.medium]

_T0 = datetime(2026, 12, 14, 6, 0, tzinfo=UTC)
_LOCK_DEPTH = 2


class _Clock:
    def __init__(self, now: datetime = _T0) -> None:
        self.now = now

    def __call__(self) -> datetime:
        return self.now

    def advance(self, minutes: float) -> None:
        self.now += timedelta(minutes=minutes)


def _db(tmp_path: Path) -> Path:
    return tmp_path / 'resume_record.db'


def _record(
    tmp_path: Path, clock: _Clock | None = None, *,
    lock_depth: int = _LOCK_DEPTH, schema_version: int = SCHEMA_VERSION,
) -> ResumeRecord:
    return ResumeRecord(
        _db(tmp_path), lock_depth=lock_depth,
        wall_time_source=clock or _Clock(), schema_version=schema_version,
    )


def _take(tmp_path: Path) -> list[ResumeRow]:
    return _record(tmp_path).take_rows_for_restart()


def _by_id(rows: list[ResumeRow]) -> dict[str, ResumeRow]:
    return {row.task_id: row for row in rows}


def _row(task_id: str = 'A', **changes: object) -> ResumeRow:
    base = ResumeRow(
        task_id=task_id, keys=frozenset({'pkg/mod'}), first_started_at=_T0,
        unclean_stops=0, lock_depth=_LOCK_DEPTH, restored_not_started=False,
    )
    return replace(base, **changes)


class TestRecordHeld:
    def test_creates_a_row_stamped_now_with_no_stops_and_no_mark(self, tmp_path: Path) -> None:
        clock = _Clock()
        _record(tmp_path, clock).record_held('A', frozenset({'pkg/a', 'pkg/b'}))

        assert _take(tmp_path) == [ResumeRow(
            task_id='A', keys=frozenset({'pkg/a', 'pkg/b'}), first_started_at=_T0,
            unclean_stops=0, lock_depth=_LOCK_DEPTH, restored_not_started=False,
        )]

    def test_first_start_read_back_is_timezone_aware(self, tmp_path: Path) -> None:
        offset_clock = _Clock(_T0.astimezone(timezone(timedelta(hours=5))))
        _record(tmp_path, offset_clock).record_held('A', frozenset({'pkg/a'}))

        (row,) = _take(tmp_path)

        assert row.first_started_at.tzinfo is not None
        assert row.first_started_at == _T0

    def test_a_later_write_replaces_keys_and_keeps_start_count_and_mark(
        self, tmp_path: Path,
    ) -> None:
        clock = _Clock()
        record = _record(tmp_path, clock)
        record.record_restored(_row('A', unclean_stops=1), unclean_stop=False)
        clock.advance(30)

        record.record_held('A', frozenset({'pkg/refined'}))

        assert _take(tmp_path) == [_row(
            'A', keys=frozenset({'pkg/refined'}), unclean_stops=1, restored_not_started=True,
        )]

    def test_a_later_write_takes_the_writers_lock_depth(self, tmp_path: Path) -> None:
        _record(tmp_path, lock_depth=2).record_held('A', frozenset({'pkg/a'}))
        _record(tmp_path, lock_depth=3).record_held('A', frozenset({'pkg/a/x'}))

        (row,) = _take(tmp_path)

        assert row.lock_depth == 3
        assert row.keys == frozenset({'pkg/a/x'})

    def test_a_write_over_a_row_of_another_schema_version_replaces_the_row_whole(
        self, tmp_path: Path,
    ) -> None:
        clock = _Clock()
        other = _record(tmp_path, clock, schema_version=SCHEMA_VERSION + 1)
        other.record_restored(
            _row('A', unclean_stops=2, first_started_at=_T0 - timedelta(hours=3)),
            unclean_stop=False,
        )
        clock.advance(30)

        _record(tmp_path, clock).record_held('A', frozenset({'pkg/refined'}))

        assert _take(tmp_path) == [_row(
            'A', keys=frozenset({'pkg/refined'}), first_started_at=_T0 + timedelta(minutes=30),
        )]

    def test_refuses_empty_keys_as_a_row_does(self, tmp_path: Path) -> None:
        with pytest.raises(ValueError) as from_row:
            _row(keys=frozenset())
        with pytest.raises(ValueError) as from_record_held:
            _record(tmp_path).record_held('A', frozenset())

        assert str(from_record_held.value) == str(from_row.value)
        assert _take(tmp_path) == []


class TestRecordReleased:
    def test_release_removes_the_row(self, tmp_path: Path) -> None:
        record = _record(tmp_path)
        record.record_held('A', frozenset({'pkg/a'}))
        record.record_held('B', frozenset({'pkg/b'}))

        assert record.record_released('A', shutting_down=False) is True

        assert [row.task_id for row in _take(tmp_path)] == ['B']

    def test_release_while_shutting_down_keeps_the_row_unchanged(self, tmp_path: Path) -> None:
        record = _record(tmp_path)
        record.record_held('A', frozenset({'pkg/a'}))

        assert record.record_released('A', shutting_down=True) is False

        assert _take(tmp_path) == [_row('A', keys=frozenset({'pkg/a'}))]

    def test_release_of_a_task_with_no_row_is_a_no_op(self, tmp_path: Path) -> None:
        _record(tmp_path).record_released('A', shutting_down=False)

        assert _take(tmp_path) == []


class TestRecordRestored:
    def test_writes_the_row_back_marked_with_its_start_and_count(self, tmp_path: Path) -> None:
        old = _row('A', unclean_stops=1, first_started_at=_T0 - timedelta(hours=3))

        _record(tmp_path).record_restored(old, unclean_stop=False)

        assert _take(tmp_path) == [_row(
            'A', unclean_stops=1, first_started_at=_T0 - timedelta(hours=3),
            restored_not_started=True,
        )]

    def test_an_unclean_stop_adds_one_to_the_count(self, tmp_path: Path) -> None:
        _record(tmp_path).record_restored(_row('A', unclean_stops=1), unclean_stop=True)

        (row,) = _take(tmp_path)

        assert row.unclean_stops == 2
        assert row.restored_not_started is True

    def test_restored_rows_keep_their_own_lock_depth(self, tmp_path: Path) -> None:
        _record(tmp_path, lock_depth=3).record_restored(_row('A', lock_depth=2), unclean_stop=False)

        (row,) = _take(tmp_path)

        assert row.lock_depth == 2


class TestRecordStartedAndOutcome:
    def test_started_clears_the_mark(self, tmp_path: Path) -> None:
        record = _record(tmp_path)
        record.record_restored(_row('A', unclean_stops=1), unclean_stop=False)

        record.record_started('A')

        assert _take(tmp_path) == [_row('A', unclean_stops=1, restored_not_started=False)]

    def test_outcome_sets_the_count_to_zero(self, tmp_path: Path) -> None:
        record = _record(tmp_path)
        record.record_restored(_row('A', unclean_stops=2), unclean_stop=False)

        record.record_outcome('A')

        assert _take(tmp_path) == [_row('A', unclean_stops=0, restored_not_started=True)]

    def test_both_are_no_ops_for_a_task_with_no_row(self, tmp_path: Path) -> None:
        record = _record(tmp_path)

        record.record_started('A')
        record.record_outcome('A')

        assert _take(tmp_path) == []


class TestTakeRowsForRestart:
    def test_returns_oldest_first_start_first_and_equal_starts_by_id(
        self, tmp_path: Path,
    ) -> None:
        clock = _Clock()
        record = _record(tmp_path, clock)
        record.record_held('late', frozenset({'pkg/late'}))
        record.record_restored(_row('abc', first_started_at=_T0 - timedelta(hours=1)), unclean_stop=False)
        record.record_restored(_row('10', first_started_at=_T0 - timedelta(hours=1)), unclean_stop=False)
        record.record_restored(_row('9', first_started_at=_T0 - timedelta(hours=1)), unclean_stop=False)
        record.record_restored(_row('oldest', first_started_at=_T0 - timedelta(days=1)), unclean_stop=False)

        rows = _take(tmp_path)

        assert [row.task_id for row in rows] == ['oldest', '9', '10', 'abc', 'late']

    def test_take_clears_the_table(self, tmp_path: Path) -> None:
        record = _record(tmp_path)
        record.record_held('A', frozenset({'pkg/a'}))

        assert [row.task_id for row in record.take_rows_for_restart()] == ['A']
        assert record.take_rows_for_restart() == []
        assert _take(tmp_path) == []

    def test_a_fresh_instance_over_the_same_file_reads_the_same_rows(
        self, tmp_path: Path,
    ) -> None:
        clock = _Clock()
        record = _record(tmp_path, clock)
        record.record_held('A', frozenset({'pkg/a', 'pkg/b'}))
        clock.advance(5)
        record.record_held('B', frozenset({'pkg/c'}))
        record.record_restored(_row('C', unclean_stops=1), unclean_stop=True)

        restarted = ResumeRecord(_db(tmp_path), lock_depth=_LOCK_DEPTH)

        assert _by_id(restarted.take_rows_for_restart()) == {
            'A': _row('A', keys=frozenset({'pkg/a', 'pkg/b'})),
            'B': _row('B', keys=frozenset({'pkg/c'}), first_started_at=_T0 + timedelta(minutes=5)),
            'C': _row('C', unclean_stops=2, restored_not_started=True),
        }

    def test_an_unknown_schema_version_returns_nothing_clears_and_warns_once(
        self, tmp_path: Path, caplog: pytest.LogCaptureFixture,
    ) -> None:
        future = SCHEMA_VERSION + 1
        _record(tmp_path).record_held('current', frozenset({'pkg/current'}))
        newer = _record(tmp_path, schema_version=future)
        newer.record_held('A', frozenset({'pkg/a'}))
        newer.record_held('B', frozenset({'pkg/b'}))

        with caplog.at_level(logging.WARNING, logger='orchestrator.resume_record'):
            rows = _take(tmp_path)

        assert rows == []
        warnings = [
            r for r in caplog.records
            if r.name == 'orchestrator.resume_record' and r.levelno == logging.WARNING
        ]
        assert len(warnings) == 1
        assert str(future) in warnings[0].getMessage()
        assert _take(tmp_path) == []
        assert _record(tmp_path, schema_version=future).take_rows_for_restart() == []

    def test_an_unreadable_row_raises_naming_its_task_and_the_table_is_cleared(
        self, tmp_path: Path,
    ) -> None:
        record = _record(tmp_path)
        record.record_held('A', frozenset({'pkg/a'}))
        record.record_held('B', frozenset({'pkg/b'}))
        conn = sqlite3.connect(str(_db(tmp_path)))
        try:
            with conn:
                updated = conn.execute(
                    "UPDATE resume_rows SET keys='not json [' WHERE task_id='B'",
                ).rowcount
        finally:
            conn.close()
        assert updated == 1

        with pytest.raises(ResumeRowUnreadable, match='B') as raised:
            _take(tmp_path)

        assert raised.value.task_id == 'B'
        assert _take(tmp_path) == []


class TestResumeRowValidation:
    def test_refuses_a_naive_first_start(self) -> None:
        naive = datetime(2026, 12, 14, 6, 0)

        with pytest.raises(ValueError, match=naive.isoformat()):
            _row(first_started_at=naive)

    def test_refuses_a_negative_count(self) -> None:
        with pytest.raises(ValueError, match='-1'):
            _row(unclean_stops=-1)

    def test_refuses_empty_keys(self) -> None:
        with pytest.raises(ValueError, match='keys'):
            _row(keys=frozenset())


class TestFromConfig:
    def test_uses_the_projects_store_and_the_configs_lock_depth(self, tmp_path: Path) -> None:
        config = OrchestratorConfig(project_root=tmp_path, lock_depth=3)

        record = ResumeRecord.from_config(config)
        record.record_held('A', frozenset({'pkg/a/x'}))

        assert record.db_path == resume_record_db(tmp_path)
        (row,) = ResumeRecord(resume_record_db(tmp_path), lock_depth=2).take_rows_for_restart()
        assert row.lock_depth == 3
