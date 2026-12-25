"""Tests for shared/src/shared/runs_read/query.py (S22 beta, contract C5).

The contract under test: a ``RunsQuery`` is a value; the sync executor answers
one of three states (``Read`` / ``Absent`` / ``Unreadable``) and never raises
on a store it cannot read; ``run_query`` on a caller's connection raises
instead; a decode bug propagates from every executor; a missing required
column is a value (``SchemaTooOld`` / ``Unreadable``) or runs the fallback.
These tests build small DBs with raw sqlite3 and need no runs.db tables.
"""
from __future__ import annotations

import asyncio
import contextlib
import os
import sqlite3
from collections.abc import MutableMapping
from datetime import timedelta, timezone
from pathlib import Path

import aiosqlite
import pytest

from shared.runs_read.query import (
    Absent,
    Read,
    RunsQuery,
    SchemaTooOld,
    Unreadable,
    open_runs_db,
    parse_producer_timestamp,
    read_runs_db,
    read_runs_db_async,
    run_query,
    run_query_async,
)
from shared.tasks_db_readonly import (
    SqliteStore,
    TaskDbProblem,
    TaskDbUnreadable,
    read_only_uri,
)

pytestmark = pytest.mark.medium


def _make_db(path: Path) -> Path:
    """A store with ``t(a, b)`` holding two rows; no column ``c``."""
    with contextlib.closing(sqlite3.connect(path)) as conn:
        conn.execute("CREATE TABLE t (a INTEGER, b TEXT)")
        conn.executemany("INSERT INTO t (a, b) VALUES (?, ?)", [(1, "x"), (2, "y")])
        conn.commit()
    return path


def _pairs(rows) -> list[tuple[int, str]]:
    return [(row["a"], row["b"]) for row in rows]


_ALL_ROWS = RunsQuery(sql="SELECT a, b FROM t ORDER BY a", params=(), decode=_pairs)


def _boom(rows):
    raise ZeroDivisionError("decode bug")


# --- three-state results (boundary row 10) ----------------------------------


def test_an_absent_path_reads_as_absent_and_creates_nothing(tmp_path):
    absent = tmp_path / "nowhere" / "runs.db"

    result = read_runs_db(absent, _ALL_ROWS)

    assert result == Absent(absent.resolve())
    assert not absent.exists()
    assert not absent.parent.exists()


def test_a_directory_reads_as_unreadable(tmp_path):
    result = read_runs_db(tmp_path, _ALL_ROWS)

    assert isinstance(result, Unreadable)
    assert result.path == tmp_path.resolve()
    assert result.error_type == "TaskDbUnreadable"


def test_a_zero_byte_stub_reads_as_unreadable(tmp_path):
    stub = tmp_path / "runs.db"
    stub.write_bytes(b"")

    result = read_runs_db(stub, _ALL_ROWS)

    assert isinstance(result, Unreadable)
    assert result.path == stub.resolve()
    assert result.error_type == "TaskDbUnreadable"


def test_garbage_bytes_read_as_unreadable_with_the_runs_remedy(tmp_path):
    garbage = tmp_path / "runs.db"
    garbage.write_bytes(b"\x00\x01 this is not a database " * 64)

    result = read_runs_db(garbage, _ALL_ROWS)

    assert isinstance(result, Unreadable)
    assert result.path == garbage.resolve()
    assert result.error_type == "TaskDbUnreadable"
    assert "data/orchestrator/runs.db" in result.reason
    assert ".taskmaster" not in result.reason


@pytest.mark.skipif(os.geteuid() == 0, reason="mode 000 does not deny root")
def test_a_file_that_cannot_be_opened_reads_as_unreadable_with_sqlites_class(tmp_path):
    db = _make_db(tmp_path / "runs.db")
    db.chmod(0o000)
    try:
        result = read_runs_db(db, _ALL_ROWS)
    finally:
        db.chmod(0o600)

    assert isinstance(result, Unreadable)
    assert result.path == db.resolve()
    assert result.error_type in {"OperationalError", "DatabaseError"}


def test_a_query_naming_a_missing_table_reads_as_unreadable(tmp_path):
    db = _make_db(tmp_path / "runs.db")
    query = RunsQuery(sql="SELECT * FROM nope", params=(), decode=list)

    result = read_runs_db(db, query)

    assert isinstance(result, Unreadable)
    assert "no such table" in result.reason
    assert result.error_type == "OperationalError"


def test_a_readable_store_answers_read(tmp_path):
    db = _make_db(tmp_path / "runs.db")

    assert read_runs_db(db, _ALL_ROWS) == Read([(1, "x"), (2, "y")])


def test_decode_receives_sqlite_rows(tmp_path):
    db = _make_db(tmp_path / "runs.db")
    seen: list[object] = []
    query = RunsQuery(
        sql="SELECT a, b FROM t", params=(), decode=lambda rows: seen.extend(rows)
    )

    read_runs_db(db, query)

    assert seen
    assert all(type(row) is sqlite3.Row for row in seen)


def test_a_decode_bug_propagates_from_read_runs_db(tmp_path):
    db = _make_db(tmp_path / "runs.db")
    query = RunsQuery(sql="SELECT a FROM t", params=(), decode=_boom)

    with pytest.raises(ZeroDivisionError):
        read_runs_db(db, query)


def test_a_decode_bug_propagates_from_run_query(tmp_path):
    db = _make_db(tmp_path / "runs.db")
    query = RunsQuery(sql="SELECT a FROM t", params=(), decode=_boom)

    with contextlib.closing(sqlite3.connect(db)) as conn, pytest.raises(ZeroDivisionError):
        run_query(conn, query)


async def test_a_decode_bug_propagates_from_read_runs_db_async(tmp_path):
    db = _make_db(tmp_path / "runs.db")
    query = RunsQuery(sql="SELECT a FROM t", params=(), decode=_boom)

    with pytest.raises(ZeroDivisionError):
        await read_runs_db_async(None, query, path=db)
    async with aiosqlite.connect(read_only_uri(db), uri=True) as conn:
        with pytest.raises(ZeroDivisionError):
            await read_runs_db_async(conn, query, path=db)


# --- schema skew (D4b) -------------------------------------------------------


def _needs_c(decode=_pairs, fallback=None) -> RunsQuery:
    return RunsQuery(
        sql="SELECT a, b, c FROM t",
        params=(),
        decode=decode,
        requires_columns={"t": frozenset({"c"})},
        fallback=fallback,
    )


def test_a_missing_required_column_without_fallback_reads_as_schema_too_old(tmp_path):
    db = _make_db(tmp_path / "runs.db")

    result = read_runs_db(db, _needs_c())

    assert result == Unreadable(db.resolve(), "schema older than t.c", "SchemaTooOld")


def test_a_missing_required_column_runs_the_fallback(tmp_path):
    db = _make_db(tmp_path / "runs.db")

    result = read_runs_db(db, _needs_c(fallback=_ALL_ROWS))

    assert result == Read([(1, "x"), (2, "y")])


def test_a_requirement_on_a_missing_table_reports_that_tables_column(tmp_path):
    db = _make_db(tmp_path / "runs.db")
    query = RunsQuery(
        sql="SELECT z FROM gone",
        params=(),
        decode=list,
        requires_columns={"gone": frozenset({"z", "y"})},
    )

    result = read_runs_db(db, query)

    assert result == Unreadable(db.resolve(), "schema older than gone.y", "SchemaTooOld")


def test_when_no_variant_is_usable_the_last_variants_first_missing_column_is_named(
    tmp_path,
):
    db = _make_db(tmp_path / "runs.db")
    last = RunsQuery(
        sql="SELECT 1",
        params=(),
        decode=list,
        requires_columns={"t": frozenset({"q", "p"}), "s": frozenset({"x"})},
    )
    query = _needs_c(fallback=last)

    result = read_runs_db(db, query)

    assert result == Unreadable(db.resolve(), "schema older than s.x", "SchemaTooOld")


def test_a_satisfied_requirement_runs_the_primary_variant(tmp_path):
    db = _make_db(tmp_path / "runs.db")
    query = RunsQuery(
        sql="SELECT a, b FROM t ORDER BY a DESC",
        params=(),
        decode=_pairs,
        requires_columns={"t": frozenset({"a", "b"})},
        fallback=_ALL_ROWS,
    )

    assert read_runs_db(db, query) == Read([(2, "y"), (1, "x")])


def test_a_query_without_requirements_runs_on_the_skewed_db(tmp_path):
    db = _make_db(tmp_path / "runs.db")

    assert read_runs_db(db, _needs_c()) != Read([(1, "x"), (2, "y")])
    assert read_runs_db(db, _ALL_ROWS) == Read([(1, "x"), (2, "y")])


# --- run_query on a caller's connection -------------------------------------


def test_run_query_returns_the_decoded_value(tmp_path):
    db = _make_db(tmp_path / "runs.db")

    with contextlib.closing(sqlite3.connect(db)) as conn:
        assert run_query(conn, _ALL_ROWS) == [(1, "x"), (2, "y")]


def test_run_query_raises_schema_too_old_carrying_table_and_column(tmp_path):
    db = _make_db(tmp_path / "runs.db")

    with (
        contextlib.closing(sqlite3.connect(db)) as conn,
        pytest.raises(SchemaTooOld) as excinfo,
    ):
        run_query(conn, _needs_c())

    assert excinfo.value.table == "t"
    assert excinfo.value.column == "c"
    assert str(excinfo.value) == "schema older than t.c"


def test_run_query_raises_sqlite_errors(tmp_path):
    db = _make_db(tmp_path / "runs.db")
    query = RunsQuery(sql="SELECT * FROM nope", params=(), decode=list)

    with contextlib.closing(sqlite3.connect(db)) as conn, pytest.raises(sqlite3.Error):
        run_query(conn, query)


def test_run_query_leaves_the_connections_row_factory_alone(tmp_path):
    db = _make_db(tmp_path / "runs.db")

    def factory(cursor, row):
        return ("mine", *row)

    with contextlib.closing(sqlite3.connect(db)) as conn:
        conn.row_factory = factory
        value = run_query(conn, _needs_c(fallback=_ALL_ROWS))

        assert conn.row_factory is factory
        assert conn.execute("SELECT a FROM t ORDER BY a").fetchone() == ("mine", 1)
    assert value == [(1, "x"), (2, "y")]


# --- INV-8: the sync executors run only off the event loop ------------------


async def test_read_runs_db_refuses_the_event_loop_thread(tmp_path):
    db = _make_db(tmp_path / "runs.db")

    with pytest.raises(RuntimeError) as excinfo:
        read_runs_db(db, _ALL_ROWS)

    assert "INV-8" in str(excinfo.value)
    assert "asyncio.to_thread" in str(excinfo.value)


async def test_run_query_refuses_the_event_loop_thread(tmp_path):
    db = _make_db(tmp_path / "runs.db")

    with contextlib.closing(sqlite3.connect(db)) as conn, pytest.raises(RuntimeError) as excinfo:
        run_query(conn, _ALL_ROWS)

    assert "INV-8" in str(excinfo.value)
    assert "asyncio.to_thread" in str(excinfo.value)


async def test_the_sync_executors_answer_through_to_thread(tmp_path):
    db = _make_db(tmp_path / "runs.db")

    def on_own_connection():
        with contextlib.closing(sqlite3.connect(db)) as conn:
            return run_query(conn, _ALL_ROWS)

    assert await asyncio.to_thread(read_runs_db, db, _ALL_ROWS) == Read([(1, "x"), (2, "y")])
    assert await asyncio.to_thread(on_own_connection) == [(1, "x"), (2, "y")]


# --- read_runs_db_async ------------------------------------------------------


async def test_read_runs_db_async_without_a_connection_answers_as_the_sync_one(tmp_path):
    db = _make_db(tmp_path / "runs.db")
    absent = tmp_path / "absent.db"
    stub = tmp_path / "stub.db"
    stub.write_bytes(b"")

    for path, query in [(db, _ALL_ROWS), (absent, _ALL_ROWS), (stub, _ALL_ROWS), (db, _needs_c())]:
        expected = await asyncio.to_thread(read_runs_db, path, query)
        assert await read_runs_db_async(None, query, path=path) == expected

    assert await read_runs_db_async(None, _ALL_ROWS, path=absent) == Absent(absent.resolve())


async def test_read_runs_db_async_on_a_pooled_connection_answers_read(tmp_path):
    db = _make_db(tmp_path / "runs.db")

    async with aiosqlite.connect(read_only_uri(db), uri=True) as conn:
        result = await read_runs_db_async(conn, _needs_c(fallback=_ALL_ROWS), path=db)

    assert result == Read([(1, "x"), (2, "y")])


async def test_read_runs_db_async_on_a_pooled_connection_answers_unreadable_on_skew(
    tmp_path,
):
    db = _make_db(tmp_path / "runs.db")

    async with aiosqlite.connect(read_only_uri(db), uri=True) as conn:
        result = await read_runs_db_async(conn, _needs_c(), path=db)

    assert result == Unreadable(db.resolve(), "schema older than t.c", "SchemaTooOld")


async def test_read_runs_db_async_on_a_pooled_connection_answers_unreadable_on_a_missing_table(
    tmp_path,
):
    db = _make_db(tmp_path / "runs.db")
    query = RunsQuery(sql="SELECT * FROM nope", params=(), decode=list)

    async with aiosqlite.connect(read_only_uri(db), uri=True) as conn:
        result = await read_runs_db_async(conn, query, path=db)

    assert isinstance(result, Unreadable), result
    assert result.path == db.resolve()
    assert result.error_type == "OperationalError"
    assert "no such table" in result.reason


def _on_the_loop(rows) -> bool:
    """A decode that answers whether it ran on a thread running an event loop."""
    try:
        asyncio.get_running_loop()
    except RuntimeError:
        return False
    return True


_WHERE_DECODED = RunsQuery(sql="SELECT a FROM t", params=(), decode=_on_the_loop)


async def test_read_runs_db_async_on_a_pooled_connection_decodes_off_the_event_loop(tmp_path):
    """A large window's decode must not stall the caller's loop."""
    db = _make_db(tmp_path / "runs.db")

    async with aiosqlite.connect(read_only_uri(db), uri=True) as conn:
        result = await read_runs_db_async(conn, _WHERE_DECODED, path=db)

    assert result == Read(False)


# --- run_query_async on a caller's aiosqlite connection ----------------------


async def test_run_query_async_decodes_off_the_event_loop(tmp_path):
    db = _make_db(tmp_path / "runs.db")

    async with aiosqlite.connect(read_only_uri(db), uri=True) as conn:
        assert await run_query_async(conn, _WHERE_DECODED) is False


async def test_run_query_async_returns_the_decoded_value(tmp_path):
    db = _make_db(tmp_path / "runs.db")

    async with aiosqlite.connect(read_only_uri(db), uri=True) as conn:
        assert await run_query_async(conn, _ALL_ROWS) == [(1, "x"), (2, "y")]


async def test_run_query_async_runs_the_fallback_when_a_required_column_is_missing(tmp_path):
    db = _make_db(tmp_path / "runs.db")

    async with aiosqlite.connect(read_only_uri(db), uri=True) as conn:
        value = await run_query_async(conn, _needs_c(fallback=_ALL_ROWS))

    assert value == [(1, "x"), (2, "y")]


async def test_run_query_async_raises_schema_too_old_when_no_variant_fits(tmp_path):
    db = _make_db(tmp_path / "runs.db")

    async with aiosqlite.connect(read_only_uri(db), uri=True) as conn:
        with pytest.raises(SchemaTooOld) as excinfo:
            await run_query_async(conn, _needs_c())

    assert (excinfo.value.table, excinfo.value.column) == ("t", "c")


async def test_run_query_async_raises_sqlite_errors(tmp_path):
    db = _make_db(tmp_path / "runs.db")
    query = RunsQuery(sql="SELECT * FROM nope", params=(), decode=list)

    async with aiosqlite.connect(read_only_uri(db), uri=True) as conn:
        with pytest.raises(sqlite3.Error) as excinfo:
            await run_query_async(conn, query)

    assert "no such table" in str(excinfo.value)


async def test_run_query_async_lets_a_decode_bug_propagate(tmp_path):
    db = _make_db(tmp_path / "runs.db")
    query = RunsQuery(sql="SELECT a FROM t", params=(), decode=_boom)

    async with aiosqlite.connect(read_only_uri(db), uri=True) as conn:
        with pytest.raises(ZeroDivisionError):
            await run_query_async(conn, query)


async def test_run_query_async_leaves_the_connections_row_factory_alone(tmp_path):
    """The factory is a class: aiosqlite types ``row_factory`` as ``type | None``."""
    db = _make_db(tmp_path / "runs.db")

    class _Mine(tuple):
        def __new__(cls, cursor, row):
            return super().__new__(cls, ("mine", *row))

    async with aiosqlite.connect(read_only_uri(db), uri=True) as conn:
        conn.row_factory = _Mine
        value = await run_query_async(conn, _needs_c(fallback=_ALL_ROWS))

        assert conn.row_factory is _Mine
        async with conn.execute("SELECT a FROM t ORDER BY a") as cursor:
            assert await cursor.fetchone() == ("mine", 1)
    assert value == [(1, "x"), (2, "y")]


# --- RunsQuery construction --------------------------------------------------


def _untyped_caller_builds(params):
    """A caller pyright does not check, such as one passing a value read from
    json or argparse: the caller the runtime tuple guard exists for."""
    return RunsQuery(sql="SELECT ?", params=params, decode=list)


def test_params_that_are_not_a_tuple_are_refused():
    with pytest.raises(TypeError):
        _untyped_caller_builds([1])


def _untyped_caller_requires(columns):
    """A caller pyright does not check: a bare str column set would otherwise
    freeze into a set of its characters."""
    return RunsQuery(sql="SELECT 1", params=(), decode=list, requires_columns={"t": columns})


def test_a_plain_string_column_set_is_refused_naming_it():
    with pytest.raises(TypeError) as excinfo:
        _untyped_caller_requires("charter_class")

    assert "'charter_class'" in str(excinfo.value)
    assert "'t'" in str(excinfo.value)


def test_an_empty_required_column_set_is_refused_naming_the_table():
    with pytest.raises(ValueError) as excinfo:
        RunsQuery(sql="SELECT 1", params=(), decode=list, requires_columns={"t": frozenset()})

    assert "'t'" in str(excinfo.value)


@pytest.mark.parametrize("bad", ["t; DROP TABLE t", "1t", "", "a b", "t)"])
def test_a_table_name_that_is_not_an_identifier_is_refused_naming_it(bad):
    with pytest.raises(ValueError) as excinfo:
        RunsQuery(
            sql="SELECT 1", params=(), decode=list, requires_columns={bad: frozenset({"c"})}
        )

    assert repr(bad) in str(excinfo.value)


def test_requires_columns_is_frozen_against_the_callers_dict():
    requirements: dict[str, frozenset[str]] = {"t": frozenset({"c"})}
    query = RunsQuery(sql="SELECT 1", params=(), decode=list, requires_columns=requirements)

    requirements["u"] = frozenset({"d"})

    assert dict(query.requires_columns) == {"t": frozenset({"c"})}
    assert isinstance(query.requires_columns["t"], frozenset)
    assert not isinstance(query.requires_columns, MutableMapping)


# --- open_runs_db ------------------------------------------------------------


def test_open_runs_db_refuses_an_absent_path_as_the_runs_store(tmp_path):
    with pytest.raises(TaskDbUnreadable) as excinfo:
        open_runs_db(tmp_path / "runs.db")

    assert excinfo.value.store is SqliteStore.RUNS
    assert excinfo.value.reason is TaskDbProblem.ABSENT


def test_parse_producer_timestamp_answers_the_aware_instant():
    parsed = parse_producer_timestamp("2026-10-27T10:00:00+00:00")
    other = parse_producer_timestamp("2026-10-27T12:00:00+02:00")

    assert parsed.utcoffset() == timedelta(0)
    assert parsed == other
    assert other.tzinfo == timezone(timedelta(hours=2))


def test_parse_producer_timestamp_refuses_a_naive_text_naming_it():
    with pytest.raises(ValueError) as excinfo:
        parse_producer_timestamp("2026-10-27T10:00:00")

    assert "2026-10-27T10:00:00" in str(excinfo.value)
    assert "offset" in str(excinfo.value)
