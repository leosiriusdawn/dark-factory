"""The orchestrator suite's scratch stores and files skip fsync: conftest selects SCRATCH durability.

Every store and durable file here lives on a throwaway tmp dir that no test power-fails, and under
host I/O load the FULL triad's fsync per commit dominated the I/O-bound files (task 13878).  The
same selection skips the Python-level fsyncs of durable file writes, through
``shared.durability.durable_fsync`` (task 13893).  A test that asserts the production pragma
values or real fsync calls opts back to FULL with ``production_durability``.
"""

from __future__ import annotations

import os
import sqlite3
import stat
from pathlib import Path

import pytest
from shared.safe_io import atomic_write_text
from shared.sqlite_durability import DURABILITY_TRIAD, SCRATCH_TRIAD, active_triad
from shared.sqlite_sync_base import apply_full_durability_pragmas_sync


def _store_connection_reads(db_path: Path) -> tuple[str, int]:
    """journal_mode and synchronous on a connection configured as every orchestrator store does."""
    conn = sqlite3.connect(db_path)
    try:
        apply_full_durability_pragmas_sync(conn, busy_timeout_ms=5000)
        (journal_mode,) = conn.execute('PRAGMA journal_mode').fetchone()
        (synchronous,) = conn.execute('PRAGMA synchronous').fetchone()
    finally:
        conn.close()
    return journal_mode, synchronous


def test_an_unmarked_test_runs_under_the_scratch_triad(tmp_path: Path) -> None:
    """A ``production_durability`` test's FULL selection ends with it by ``use_durability``'s restore.

    That restore, not test order, is the non-leak guard:
    shared/tests/test_durability.py::test_a_nested_selection_restores_the_enclosing_one
    and ::test_a_raising_body_still_restores_the_selection.
    """
    assert active_triad() == SCRATCH_TRIAD
    assert _store_connection_reads(tmp_path / 'store.db') == ('wal', 0)


@pytest.mark.production_durability
def test_a_production_durability_test_sees_the_production_triad(tmp_path: Path) -> None:
    assert active_triad() == DURABILITY_TRIAD
    assert _store_connection_reads(tmp_path / 'store.db') == ('wal', 2)


@pytest.fixture
def fsyncs(monkeypatch: pytest.MonkeyPatch) -> list[str]:
    """The kind ('file' or 'dir') of every fd handed to ``os.fsync``; each call still reaches the real fsync."""
    kinds: list[str] = []
    real_fsync = os.fsync

    def recorder(fd: int) -> None:
        kinds.append('dir' if stat.S_ISDIR(os.fstat(fd).st_mode) else 'file')
        real_fsync(fd)

    monkeypatch.setattr(os, 'fsync', recorder)
    return kinds


def test_an_unmarked_tests_durable_file_write_makes_no_fsync(tmp_path: Path, fsyncs: list[str]) -> None:
    atomic_write_text(tmp_path / 'f', 'x', fsync=True)
    assert fsyncs == []


@pytest.mark.production_durability
def test_a_production_durability_tests_durable_file_write_fsyncs_file_and_directory(
    tmp_path: Path, fsyncs: list[str],
) -> None:
    atomic_write_text(tmp_path / 'f', 'x', fsync=True)
    assert fsyncs == ['file', 'dir']
