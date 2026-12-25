"""erase_history_text over real history files written by mem0's own SQLiteManager."""

import sqlite3
from pathlib import Path

import pytest
from mem0.memory.storage import SQLiteManager

from fused_memory.backends.mem0_history import (
    IN_MEMORY_HISTORY_DB,
    HistoryEraseFailed,
    erase_history_text,
)

SECRET = 'sk-FAKE-SECRET-0123456789'
SECRET_TEXT = f'deploy uses token {SECRET} for the api'
OLDER_TEXT = SECRET_TEXT + ' (verified)'
REDACTED = 'deploy uses token [REDACTED: api token] for the api (verified)'

_ROWS = (
    'SELECT id, memory_id, old_memory, new_memory, event, created_at, updated_at,'
    ' is_deleted, actor_id, role FROM history'
)


def _stamp(n: int) -> str:
    return f'2026-12-14T00:{n // 60:02d}:{n % 60:02d}+00:00'


@pytest.fixture
def history(tmp_path: Path) -> Path:
    """A history file of 103 rows: 'm1''s three versions between 100 other records' ADD rows.

    The surrounding rows make the freed bytes of 'm1''s texts outlive a NULL
    without secure_delete, so the file-bytes test can tell the two apart.
    """
    path = tmp_path / 'history.db'
    db = SQLiteManager(str(path))
    try:
        for n in range(50):
            db.add_history(f'o{n}', None, f'other memory number {n} ' * 4, 'ADD',
                           created_at=_stamp(n), updated_at=None)
        db.add_history('m1', None, SECRET_TEXT, 'ADD', created_at=_stamp(50), updated_at=None)
        db.add_history('m1', SECRET_TEXT, OLDER_TEXT, 'UPDATE',
                       created_at=_stamp(50), updated_at=_stamp(51))
        db.add_history('m1', OLDER_TEXT, REDACTED, 'UPDATE',
                       created_at=_stamp(50), updated_at=_stamp(52))
        for n in range(50, 100):
            db.add_history(f'o{n}', None, f'other memory number {n} ' * 4, 'ADD',
                           created_at=_stamp(n + 3), updated_at=None)
    finally:
        db.close()
    return path


def _rows(path: Path, where: str, *args: str) -> list[tuple]:
    conn = sqlite3.connect(path)
    try:
        return conn.execute(f'{_ROWS} WHERE {where} ORDER BY rowid', args).fetchall()
    finally:
        conn.close()


def _m1_history(path: Path) -> list[dict]:
    db = SQLiteManager(str(path))
    try:
        return db.get_history('m1')
    finally:
        db.close()


class TestEraseHistoryText:
    def test_every_text_of_the_record_but_the_kept_one_is_gone(self, history: Path):
        before = _m1_history(history)

        changed = erase_history_text(str(history), 'm1', keep=REDACTED)

        after = _m1_history(history)
        assert changed == 3
        assert [row['event'] for row in after] == ['ADD', 'UPDATE', 'UPDATE']
        for row in after:
            assert row['old_memory'] in (None, REDACTED)
            assert row['new_memory'] in (None, REDACTED)
        assert after[-1]['new_memory'] == REDACTED
        skeleton = ('id', 'event', 'created_at', 'updated_at', 'is_deleted', 'actor_id', 'role')
        assert [{k: r[k] for k in skeleton} for r in after] == [
            {k: r[k] for k in skeleton} for r in before
        ]

    def test_other_records_rows_are_untouched(self, history: Path):
        before = _rows(history, 'memory_id != ?', 'm1')

        erase_history_text(str(history), 'm1', keep=REDACTED)

        assert _rows(history, 'memory_id != ?', 'm1') == before
        assert len(before) == 100

    def test_the_secret_bytes_are_gone_from_every_file(self, history: Path):
        assert SECRET.encode() in history.read_bytes()

        erase_history_text(str(history), 'm1', keep=REDACTED)

        files = [p for p in history.parent.iterdir() if p.is_file()]
        assert history in files
        for leftover in files:
            assert SECRET.encode() not in leftover.read_bytes(), leftover.name

    def test_a_repeat_changes_nothing(self, history: Path):
        erase_history_text(str(history), 'm1', keep=REDACTED)
        settled = _rows(history, '1 = 1')

        assert erase_history_text(str(history), 'm1', keep=REDACTED) == 0
        assert _rows(history, '1 = 1') == settled

    def test_an_in_memory_history_is_left_alone(self):
        assert erase_history_text(IN_MEMORY_HISTORY_DB, 'm1', keep='x') == 0


class TestHistoryEraseFailed:
    def test_a_missing_file_fails_loudly_and_is_not_created(self, tmp_path: Path):
        missing = tmp_path / 'absent' / 'history.db'

        with pytest.raises(HistoryEraseFailed) as caught:
            erase_history_text(str(missing), 'm1', keep=REDACTED)

        assert 'm1' in str(caught.value)
        assert str(missing) in str(caught.value)
        assert not missing.exists()

    def test_a_file_without_a_history_table_fails_loudly(self, tmp_path: Path):
        empty = tmp_path / 'empty.db'
        sqlite3.connect(empty).close()

        with pytest.raises(HistoryEraseFailed) as caught:
            erase_history_text(str(empty), 'm1', keep=REDACTED)

        assert 'm1' in str(caught.value)
        assert str(empty) in str(caught.value)
