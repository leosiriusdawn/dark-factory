"""Tests for shared.invocation_attempts, against real temp SQLite files.

The predicate names the one runs.db ``invocations`` row that stands for an
invocation: the attempt it returned. A table older than the ``returned``
column holds only returned attempts, so there the predicate is the literal
``1``, and a reader of an un-migrated store keeps counting every row.
"""

from __future__ import annotations

import sqlite3
from pathlib import Path

import aiosqlite
import pytest

from shared.invocation_attempts import (
    ATTEMPT_COLUMNS,
    returned_attempt_predicate,
    returned_attempt_sql,
    returned_attempt_sql_sync,
)

_LEGACY_INVOCATIONS = 'CREATE TABLE invocations (id INTEGER PRIMARY KEY, cost_usd REAL)'
_ATTEMPT_INVOCATIONS = (
    'CREATE TABLE invocations (id INTEGER PRIMARY KEY, cost_usd REAL, '
    'invocation_id TEXT, attempt INTEGER NOT NULL DEFAULT 1, '
    'returned INTEGER NOT NULL DEFAULT 1)'
)
_COUNT_SQL = 'SELECT COUNT(*), SUM(cost_usd) FROM invocations WHERE {predicate}'


def _attempt_db(path: Path) -> None:
    conn = sqlite3.connect(path)
    try:
        conn.execute(_ATTEMPT_INVOCATIONS)
        conn.executemany(
            'INSERT INTO invocations (cost_usd, invocation_id, attempt, returned) '
            'VALUES (?, ?, ?, ?)',
            [(0.5, 'inv-1', 1, 0), (0.25, 'inv-1', 2, 0), (1.25, 'inv-1', 3, 1)],
        )
        conn.commit()
    finally:
        conn.close()


def _legacy_db(path: Path) -> None:
    conn = sqlite3.connect(path)
    try:
        conn.execute(_LEGACY_INVOCATIONS)
        conn.executemany('INSERT INTO invocations (cost_usd) VALUES (?)', [(0.5,), (0.75,)])
        conn.commit()
    finally:
        conn.close()


def _empty_db(path: Path) -> None:
    conn = sqlite3.connect(path)
    try:
        conn.execute('CREATE TABLE other (a INTEGER)')
        conn.commit()
    finally:
        conn.close()


class TestReturnedAttemptPredicate:
    def test_present_column_filters_returned_rows(self) -> None:
        assert returned_attempt_predicate({'cost_usd', 'returned'}) == 'returned = 1'

    def test_alias_qualifies_the_column(self) -> None:
        assert returned_attempt_predicate(['returned'], alias='i') == 'i.returned = 1'

    @pytest.mark.parametrize('alias', [None, 'i'])
    def test_absent_column_is_the_always_true_literal(self, alias: str | None) -> None:
        assert returned_attempt_predicate({'cost_usd', 'attempt'}, alias=alias) == '1'

    @pytest.mark.parametrize('bad', ['i; DROP TABLE x', 'i.', '', '1i'])
    def test_non_identifier_alias_is_rejected(self, bad: str) -> None:
        with pytest.raises(ValueError, match='alias') as excinfo:
            returned_attempt_predicate(['returned'], alias=bad)

        assert repr(bad) in str(excinfo.value)

    def test_non_identifier_alias_is_rejected_even_without_the_column(self) -> None:
        with pytest.raises(ValueError, match='alias'):
            returned_attempt_predicate([], alias='i.')


class TestReturnedAttemptSqlSync:
    def test_attempt_table_counts_only_the_returned_attempt(self, tmp_path: Path) -> None:
        path = tmp_path / 'runs.db'
        _attempt_db(path)

        conn = sqlite3.connect(path)
        try:
            predicate = returned_attempt_sql_sync(conn)
            count, cost = conn.execute(_COUNT_SQL.format(predicate=predicate)).fetchone()
        finally:
            conn.close()

        assert predicate == 'returned = 1'
        assert (count, cost) == (1, 1.25)

    def test_alias_on_an_attempt_table(self, tmp_path: Path) -> None:
        path = tmp_path / 'runs.db'
        _attempt_db(path)

        conn = sqlite3.connect(path)
        try:
            predicate = returned_attempt_sql_sync(conn, alias='i')
            row = conn.execute(
                f'SELECT COUNT(CASE WHEN {predicate} THEN 1 END), SUM(i.cost_usd) '
                'FROM invocations i'
            ).fetchone()
        finally:
            conn.close()

        assert predicate == 'i.returned = 1'
        assert row == (1, 2.0)

    def test_legacy_table_counts_every_row(self, tmp_path: Path) -> None:
        path = tmp_path / 'legacy.db'
        _legacy_db(path)

        conn = sqlite3.connect(path)
        try:
            predicate = returned_attempt_sql_sync(conn)
            count, cost = conn.execute(_COUNT_SQL.format(predicate=predicate)).fetchone()
        finally:
            conn.close()

        assert predicate == '1'
        assert (count, cost) == (2, 1.25)

    def test_no_invocations_table_is_the_literal(self, tmp_path: Path) -> None:
        path = tmp_path / 'empty.db'
        _empty_db(path)

        conn = sqlite3.connect(path)
        try:
            assert returned_attempt_sql_sync(conn, alias='i') == '1'
        finally:
            conn.close()

    def test_row_factory_does_not_change_the_probe(self, tmp_path: Path) -> None:
        path = tmp_path / 'runs.db'
        _attempt_db(path)

        conn = sqlite3.connect(path)
        conn.row_factory = sqlite3.Row
        try:
            assert returned_attempt_sql_sync(conn) == 'returned = 1'
        finally:
            conn.close()


class TestReturnedAttemptSqlAsync:
    async def test_attempt_table_counts_only_the_returned_attempt(self, tmp_path: Path) -> None:
        path = tmp_path / 'runs.db'
        _attempt_db(path)

        async with aiosqlite.connect(path) as db:
            predicate = await returned_attempt_sql(db)
            rows = await db.execute_fetchall(_COUNT_SQL.format(predicate=predicate))

        assert predicate == 'returned = 1'
        assert [tuple(row) for row in rows] == [(1, 1.25)]

    async def test_dashboard_row_factory_with_alias(self, tmp_path: Path) -> None:
        path = tmp_path / 'runs.db'
        _attempt_db(path)

        async with aiosqlite.connect(path) as db:
            db.row_factory = aiosqlite.Row
            predicate = await returned_attempt_sql(db, alias='i')

        assert predicate == 'i.returned = 1'

    async def test_legacy_table_counts_every_row(self, tmp_path: Path) -> None:
        path = tmp_path / 'legacy.db'
        _legacy_db(path)

        async with aiosqlite.connect(path) as db:
            db.row_factory = aiosqlite.Row
            predicate = await returned_attempt_sql(db)
            rows = await db.execute_fetchall(_COUNT_SQL.format(predicate=predicate))

        assert predicate == '1'
        assert [tuple(row) for row in rows] == [(2, 1.25)]

    async def test_no_invocations_table_is_the_literal(self, tmp_path: Path) -> None:
        path = tmp_path / 'empty.db'
        _empty_db(path)

        async with aiosqlite.connect(path) as db:
            assert await returned_attempt_sql(db) == '1'


class TestAttemptColumns:
    def test_names_and_order(self) -> None:
        assert tuple(name for name, _ddl in ATTEMPT_COLUMNS) == (
            'invocation_id',
            'attempt',
            'returned',
        )

    def test_ddl_tails_make_a_legacy_row_its_returned_first_attempt(
        self, tmp_path: Path
    ) -> None:
        path = tmp_path / 'legacy.db'
        _legacy_db(path)

        conn = sqlite3.connect(path)
        try:
            for name, ddl in ATTEMPT_COLUMNS:
                conn.execute(f'ALTER TABLE invocations ADD COLUMN {name} {ddl}')
            conn.commit()
            rows = conn.execute(
                'SELECT invocation_id, attempt, returned FROM invocations ORDER BY id'
            ).fetchall()
        finally:
            conn.close()

        assert rows == [(None, 1, 1), (None, 1, 1)]
