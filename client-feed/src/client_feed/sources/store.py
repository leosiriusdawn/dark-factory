"""The one read-only opener for a project's sqlite stores; a store that cannot be read raises, never reads as empty."""

from __future__ import annotations

import sqlite3
from collections.abc import Iterator
from contextlib import contextmanager, suppress
from enum import StrEnum
from pathlib import Path

from shared.tasks_db_readonly import SqliteStore, TaskDbProblem, TaskDbUnreadable, connect_ro

from client_feed.contract import Source


class StoreProblem(StrEnum):
    MISSING = 'missing'
    UNREADABLE = 'unreadable'


class StoreReadError(Exception):
    """A store that cannot be read; its str names the store relative to the root."""

    def __init__(self, *, source: Source, relpath: Path, problem: StoreProblem, detail: str) -> None:
        self.source = source
        self.relpath = relpath
        self.problem = problem
        self.detail = detail
        super().__init__(f'{source} store {relpath} is {problem}: {detail}')


@contextmanager
def read_only(
    root: Path, db_path: Path, *, source: Source, store: SqliteStore
) -> Iterator[sqlite3.Connection]:
    """A query-only connection to `db_path` under `root`, every query in the block reading one snapshot.

    It opens through shared/src/shared/tasks_db_readonly.py::connect_ro as *store*; a refusal's detail
    is its structured reason, never its message, which names the absolute path.
    """
    relpath = db_path.relative_to(root)
    try:
        conn = connect_ro(db_path, store=store)
    except TaskDbUnreadable as exc:
        if exc.reason is TaskDbProblem.ABSENT:
            raise StoreReadError(
                source=source, relpath=relpath, problem=StoreProblem.MISSING, detail='no such file'
            ) from exc
        raise StoreReadError(
            source=source, relpath=relpath, problem=StoreProblem.UNREADABLE, detail=exc.reason.value
        ) from exc
    except (sqlite3.Error, OSError) as exc:
        raise StoreReadError(
            source=source, relpath=relpath, problem=StoreProblem.UNREADABLE, detail=str(exc)
        ) from exc
    try:
        conn.execute('PRAGMA query_only = ON')
        conn.execute('BEGIN')
        yield conn
    except sqlite3.Error as exc:
        raise StoreReadError(
            source=source, relpath=relpath, problem=StoreProblem.UNREADABLE, detail=str(exc)
        ) from exc
    finally:
        with suppress(sqlite3.Error):
            conn.rollback()
        conn.close()
