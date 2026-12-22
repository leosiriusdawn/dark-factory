"""The trees merge verifies ran on, read from runs.db without writing to it (task 13330, PRD A7 leaf R2)."""

from __future__ import annotations

import sqlite3
from datetime import UTC, datetime, timedelta, timezone
from pathlib import Path

import pytest
from _stage1_figures_fixtures import MergeVerifyRow, write_merge_verifies

from orchestrator.merge_test_schedule.run_reason_code import RUN_REASONS_FIELD
from orchestrator.verify_cache.merge_verified_trees import (
    EventsUnreadable,
    MalformedScheduleBlock,
    MergeVerifies,
    MergeVerify,
    NoEvents,
    NoScheduleBlock,
    ScheduleRunReasons,
    read_merge_verifies,
)

_T0 = datetime(2026, 12, 9, 3, 0, tzinfo=UTC)


def _insert(db: Path, event_type: str, at: datetime, data: str) -> None:
    connection = sqlite3.connect(str(db))
    try:
        connection.execute(
            'INSERT INTO events (timestamp, run_id, event_type, data) VALUES (?, ?, ?, ?)',
            (at.isoformat(), 'fixture', event_type, data),
        )
        connection.commit()
    finally:
        connection.close()


class TestRead:
    def test_merge_verifies_at_or_after_since_in_event_id_order(self, tmp_path: Path) -> None:
        db = tmp_path / 'runs.db'
        write_merge_verifies(db, [
            MergeVerifyRow(_T0 - timedelta(seconds=1), 'a' * 40, task_id='1'),
            MergeVerifyRow(_T0 + timedelta(hours=2), 'b' * 40, task_id='2'),
            MergeVerifyRow(_T0, 'c' * 40, passed=False, task_id='3'),
        ])
        _insert(db, 'merge_verify_cancelled', _T0 + timedelta(hours=1), '{"merge_sha": "dddd"}')

        assert read_merge_verifies(db, _T0) == MergeVerifies((
            MergeVerify(2, _T0 + timedelta(hours=2), '2', 'b' * 40),
            MergeVerify(3, _T0, '3', 'c' * 40),
        ))

    def test_a_time_with_another_offset_is_compared_as_the_instant_it_is(self, tmp_path: Path) -> None:
        db = tmp_path / 'runs.db'
        write_merge_verifies(db, [])
        east = datetime(2026, 12, 9, 4, 30, tzinfo=UTC).astimezone(timezone(timedelta(hours=5)))
        _insert(db, 'merge_verify', east, '{"merge_sha": "' + 'e' * 40 + '"}')

        found = read_merge_verifies(db, _T0 + timedelta(hours=1))

        assert isinstance(found, MergeVerifies)
        assert [(verify.at, verify.merge_sha) for verify in found.verifies] == [(east, 'e' * 40)]
        assert found.verifies[0].at.tzinfo is not None

    def test_a_row_without_a_string_merge_sha_is_kept_with_none(self, tmp_path: Path) -> None:
        db = tmp_path / 'runs.db'
        write_merge_verifies(db, [MergeVerifyRow(_T0, None)])
        _insert(db, 'merge_verify', _T0, '{"merge_sha": 7}')
        _insert(db, 'merge_verify', _T0, 'not json')

        found = read_merge_verifies(db, _T0)

        assert isinstance(found, MergeVerifies)
        assert [verify.merge_sha for verify in found.verifies] == [None, None, None]


def _read_one(db: Path, schedule: dict[str, object] | None) -> MergeVerify:
    write_merge_verifies(db, [MergeVerifyRow(_T0, 'a' * 40, schedule=schedule)])
    found = read_merge_verifies(db, _T0)
    assert isinstance(found, MergeVerifies)
    (verify,) = found.verifies
    return verify


class TestScheduleBlock:
    @pytest.mark.parametrize('schedule', [None, {'enumeration_digest': 'd' * 64}], ids=['no block', 'no code'])
    def test_an_event_without_the_code_reads_as_no_block(
        self, tmp_path: Path, schedule: dict[str, object] | None
    ) -> None:
        assert _read_one(tmp_path / 'runs.db', schedule).run_reasons == NoScheduleBlock()

    def test_a_block_with_a_string_digest_and_code_reads_as_both(self, tmp_path: Path) -> None:
        verify = _read_one(tmp_path / 'runs.db', {'enumeration_digest': 'd' * 64, RUN_REASONS_FIELD: 'cv-'})

        assert verify.run_reasons == ScheduleRunReasons('d' * 64, 'cv-')

    @pytest.mark.parametrize(
        ('block', 'field'),
        [
            ({'enumeration_digest': 'd' * 64, RUN_REASONS_FIELD: 7}, RUN_REASONS_FIELD),
            ({'enumeration_digest': None, RUN_REASONS_FIELD: 'cv-'}, 'enumeration_digest'),
            ({RUN_REASONS_FIELD: 'cv-'}, 'enumeration_digest'),
        ],
        ids=['code not a string', 'digest not a string', 'digest absent'],
    )
    def test_a_block_whose_field_is_not_a_string_is_malformed_naming_it(
        self, tmp_path: Path, block: dict[str, object], field: str
    ) -> None:
        verify = _read_one(tmp_path / 'runs.db', block)

        assert isinstance(verify.run_reasons, MalformedScheduleBlock)
        assert field in verify.run_reasons.reason

    def test_a_block_that_is_not_a_mapping_is_malformed(self, tmp_path: Path) -> None:
        db = tmp_path / 'runs.db'
        write_merge_verifies(db, [])
        _insert(db, 'merge_verify', _T0, '{"merge_sha": "' + 'a' * 40 + '", "schedule": ["cv-"]}')

        found = read_merge_verifies(db, _T0)

        assert isinstance(found, MergeVerifies)
        assert isinstance(found.verifies[0].run_reasons, MalformedScheduleBlock)

    def test_a_malformed_block_neither_fails_the_read_nor_changes_the_merge_sha(self, tmp_path: Path) -> None:
        verify = _read_one(tmp_path / 'runs.db', {'enumeration_digest': 3, RUN_REASONS_FIELD: ['c']})

        assert verify.merge_sha == 'a' * 40
        assert isinstance(verify.run_reasons, MalformedScheduleBlock)


class TestNothingWritten:
    def test_an_absent_db_is_no_events(self, tmp_path: Path) -> None:
        db = tmp_path / 'runs.db'
        assert read_merge_verifies(db, _T0) == NoEvents(db)
        assert not db.exists()

    def test_a_db_without_an_events_table_is_no_events(self, tmp_path: Path) -> None:
        db = tmp_path / 'runs.db'
        connection = sqlite3.connect(str(db))
        connection.execute('CREATE TABLE other (x INTEGER)')
        connection.close()

        assert read_merge_verifies(db, _T0) == NoEvents(db)


class TestUnreadable:
    def test_a_file_that_is_not_sqlite_is_unreadable_naming_it(self, tmp_path: Path) -> None:
        db = tmp_path / 'runs.db'
        db.write_bytes(b'this is not a database, not even close to one' * 20)

        found = read_merge_verifies(db, _T0)

        assert isinstance(found, EventsUnreadable)
        assert found.path == db
        assert found.error

    def test_an_events_table_without_the_columns_read_is_unreadable(self, tmp_path: Path) -> None:
        db = tmp_path / 'runs.db'
        connection = sqlite3.connect(str(db))
        connection.execute('CREATE TABLE events (id INTEGER PRIMARY KEY, event_type TEXT)')
        connection.close()

        found = read_merge_verifies(db, _T0)

        assert isinstance(found, EventsUnreadable)
        assert 'timestamp' in found.error or 'data' in found.error


class TestReadOnly:
    def test_a_read_leaves_the_db_bytes_and_mtime_unchanged(self, tmp_path: Path) -> None:
        db = tmp_path / 'runs.db'
        write_merge_verifies(db, [MergeVerifyRow(_T0, 'a' * 40)])
        before = (db.read_bytes(), db.stat().st_mtime_ns)

        assert isinstance(read_merge_verifies(db, _T0), MergeVerifies)

        assert (db.read_bytes(), db.stat().st_mtime_ns) == before
