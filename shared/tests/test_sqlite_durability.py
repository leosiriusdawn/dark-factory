"""The SQLite durability policy leaf: its declared values, its selection, and the WAL invariant."""

from __future__ import annotations

import sqlite3

import pytest

from shared.sqlite_durability import (
    DURABILITY_TRIAD,
    SCRATCH_TRIAD,
    Durability,
    SqlitePragma,
    active_triad,
    require_wal_journal_mode,
    use_durability,
)


def test_the_triad_declares_the_phase3_values():
    assert {p.name: p.value for p in DURABILITY_TRIAD} == {
        'synchronous': 2,
        'wal_autocheckpoint': 100,
        'journal_size_limit': 67108864,
    }


def _assert_statement_reads_back(db_path, pragma: SqlitePragma) -> None:
    conn = sqlite3.connect(db_path)
    try:
        conn.execute('PRAGMA journal_mode=WAL')
        conn.execute(f'PRAGMA {pragma.name}={pragma.value + 1}')
        assert conn.execute(f'PRAGMA {pragma.name}').fetchone()[0] != pragma.value
        conn.execute(pragma.statement)
        assert conn.execute(f'PRAGMA {pragma.name}').fetchone()[0] == pragma.value
    finally:
        conn.close()


@pytest.mark.parametrize('pragma', DURABILITY_TRIAD, ids=lambda p: p.name)
def test_each_triad_pragma_reads_back_the_value_it_declares(tmp_path, pragma: SqlitePragma):
    _assert_statement_reads_back(tmp_path / 'spec.db', pragma)


@pytest.mark.parametrize('pragma', SCRATCH_TRIAD, ids=lambda p: p.name)
def test_each_scratch_pragma_reads_back_the_value_it_declares(tmp_path, pragma: SqlitePragma):
    _assert_statement_reads_back(tmp_path / 'spec.db', pragma)


def test_production_durability_is_selected_by_default():
    assert active_triad() == DURABILITY_TRIAD


def test_scratch_durability_differs_from_production_only_in_fsync():
    with use_durability(Durability.SCRATCH):
        scratch = active_triad()
    assert [p.name for p in scratch] == [p.name for p in DURABILITY_TRIAD]
    production = {p.name: p.value for p in DURABILITY_TRIAD}
    assert {p.name: p.value for p in scratch} == {**production, 'synchronous': 0}


def test_a_nested_selection_restores_the_enclosing_one():
    with use_durability(Durability.SCRATCH):
        with use_durability(Durability.FULL):
            assert active_triad() == DURABILITY_TRIAD
        assert active_triad() == SCRATCH_TRIAD
    assert active_triad() == DURABILITY_TRIAD


def test_a_raising_body_still_restores_the_selection():
    with pytest.raises(ValueError, match='boom'):
        with use_durability(Durability.SCRATCH):
            raise ValueError('boom')
    assert active_triad() == DURABILITY_TRIAD


def test_require_wal_journal_mode_accepts_wal():
    assert require_wal_journal_mode(('wal',)) is None


@pytest.mark.parametrize(
    ('row', 'got'),
    [(('delete',), "'delete'"), (None, 'None')],
)
def test_require_wal_journal_mode_names_the_mode_it_got(row, got):
    with pytest.raises(RuntimeError, match='WAL') as excinfo:
        require_wal_journal_mode(row)
    assert got in str(excinfo.value)
