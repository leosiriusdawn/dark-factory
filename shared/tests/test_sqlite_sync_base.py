"""Tests for sqlite_sync_base: apply_full_durability_pragmas_sync and CheckpointResult.

Mirrors the layout of shared/tests/test_async_sqlite_base.py::TestApplyFullDurabilityPragmas
for the sync variant.
"""

from __future__ import annotations

import sqlite3
from pathlib import Path
from unittest.mock import MagicMock

_HELPER_PRAGMAS = ('journal_mode', 'busy_timeout', 'synchronous', 'wal_autocheckpoint', 'journal_size_limit')

_FULL_READBACK = {
    'journal_mode': 'wal',
    'busy_timeout': 12345,
    'synchronous': 2,  # FULL
    'wal_autocheckpoint': 100,
    'journal_size_limit': 67108864,
}


def _configured_readback(db_path: Path) -> dict[str, object]:
    """Every pragma the helper sets, read back from a connection it configured.

    busy_timeout_ms=12345 tells the configured value from any SQLite default
    (5000 is a plausible default; 12345 is not).
    """
    from shared.sqlite_sync_base import apply_full_durability_pragmas_sync

    conn = sqlite3.connect(str(db_path))
    try:
        apply_full_durability_pragmas_sync(conn, busy_timeout_ms=12345)
        return {name: conn.execute(f'PRAGMA {name}').fetchone()[0] for name in _HELPER_PRAGMAS}
    finally:
        conn.close()


class TestApplyFullDurabilityPragmasSync:
    """apply_full_durability_pragmas_sync(conn, busy_timeout_ms) sets all five PRAGMAs."""

    def test_applies_full_pragma_triad(self, tmp_path: Path) -> None:
        assert _configured_readback(tmp_path / 'test.db') == _FULL_READBACK

    def test_applies_the_scratch_triad_when_scratch_is_selected(self, tmp_path: Path) -> None:
        """Under SCRATCH only synchronous changes (0 == OFF), and the selection ends with its block."""
        from shared.sqlite_durability import Durability, use_durability

        db_path = tmp_path / 'test.db'
        with use_durability(Durability.SCRATCH):
            assert _configured_readback(db_path) == {**_FULL_READBACK, 'synchronous': 0}
        assert _configured_readback(db_path) == _FULL_READBACK

    def test_raises_runtime_error_on_non_wal_journal_mode(self) -> None:
        """Raises RuntimeError when PRAGMA journal_mode returns non-WAL result
        (e.g. 'delete' on a filesystem that doesn't support WAL)."""
        from shared.sqlite_sync_base import apply_full_durability_pragmas_sync

        mock_cursor = MagicMock()
        mock_cursor.fetchone.return_value = ('delete',)
        mock_cursor.__enter__ = MagicMock(return_value=mock_cursor)
        mock_cursor.__exit__ = MagicMock(return_value=False)

        mock_conn = MagicMock()
        mock_conn.execute.return_value = mock_cursor

        import pytest
        with pytest.raises(RuntimeError, match='WAL'):
            apply_full_durability_pragmas_sync(mock_conn, busy_timeout_ms=5000)


class TestCheckpointResultReexport:
    """CheckpointResult is re-exported from sqlite_sync_base (not a duplicate type)."""

    def test_checkpoint_result_importable(self) -> None:
        """CheckpointResult is importable from shared.sqlite_sync_base."""
        from shared.sqlite_sync_base import CheckpointResult
        assert CheckpointResult is not None

    def test_checkpoint_result_is_same_type_as_async_base(self) -> None:
        """CheckpointResult from sync module is the SAME object as from async_sqlite_base.

        This ensures it's a re-export, not a duplicate NamedTuple definition.
        """
        from shared.async_sqlite_base import CheckpointResult as AsyncCheckpointResult
        from shared.sqlite_sync_base import CheckpointResult as SyncCheckpointResult

        assert SyncCheckpointResult is AsyncCheckpointResult

    def test_checkpoint_result_namedtuple_fields(self) -> None:
        """CheckpointResult has (busy, log, checkpointed) fields."""
        from shared.sqlite_sync_base import CheckpointResult

        result = CheckpointResult(busy=0, log=5, checkpointed=5)
        assert result.busy == 0
        assert result.log == 5
        assert result.checkpointed == 5
