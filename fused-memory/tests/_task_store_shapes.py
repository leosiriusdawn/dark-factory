"""Builders for task stores on disk, in the current shape or in an older one.

:func:`full_store` is the current ``shared.task_store_schema.TASK_STORE_DDL``
shape. Each older-shape builder starts from it and removes what a later step
added, so a new column in the DDL reaches every older shape without an edit here.
"""

from __future__ import annotations

import contextlib
import json
import sqlite3
from collections.abc import Mapping, Sequence
from pathlib import Path

from shared.task_store_schema import TASK_STORE_DDL

from fused_memory.middleware.candidate_key import compute_candidate_key

CREATED_AT_COLUMNS = ('created_at', 'created_at_source')
LANDED_FILES_TABLES = ('task_landed_files', 'task_landings')


def full_store(
    db_path: Path, *, user_version: int, rows: Sequence[Mapping[str, object]] = ()
) -> None:
    """The complete ``TASK_STORE_DDL`` shape holding *rows*, stamped *user_version*."""
    db_path.parent.mkdir(parents=True, exist_ok=True)
    with contextlib.closing(sqlite3.connect(db_path)) as conn:
        conn.executescript(TASK_STORE_DDL)
        for row in rows:
            columns = ', '.join(row)
            placeholders = ', '.join('?' for _ in row)
            conn.execute(
                f'INSERT INTO tasks ({columns}) VALUES ({placeholders})', tuple(row.values())
            )
        conn.execute(f'PRAGMA user_version = {user_version}')
        conn.commit()


def store_before_landed_files(
    db_path: Path, *, user_version: int, rows: Sequence[Mapping[str, object]] = ()
) -> None:
    """The real store shape minus the v8 landed-files tables, holding *rows*, stamped *user_version*."""
    full_store(db_path, user_version=user_version, rows=rows)
    with contextlib.closing(sqlite3.connect(db_path)) as conn:
        for table in LANDED_FILES_TABLES:
            conn.execute(f'DROP TABLE {table}')
        conn.commit()


def store_without_created_at(
    db_path: Path, *, user_version: int, rows: Sequence[Mapping[str, object]] = ()
) -> None:
    """The v7 store shape minus the v6 created_at pair, holding *rows*, stamped *user_version*."""
    store_before_landed_files(db_path, user_version=user_version, rows=rows)
    with contextlib.closing(sqlite3.connect(db_path)) as conn:
        for column in CREATED_AT_COLUMNS:
            conn.execute(f'ALTER TABLE tasks DROP COLUMN {column}')
        conn.commit()


def task_row(task_id: int, **columns: object) -> dict[str, object]:
    """A pending ``master`` task row with id *task_id*; *columns* override or add columns."""
    return {
        'tag': 'master',
        'id': task_id,
        'title': f'task {task_id}',
        'status': 'pending',
        'updated_at': '2026-01-01T00:00:00.000Z',
        **columns,
    }


def store_held_at_v3(db_path: Path) -> None:
    """A v3 store whose mixed-status duplicate group keeps the v3 -> v4 step self-gated."""
    ambiguous = {
        'title': 'Ambiguous task',
        'metadata': json.dumps({'files': ['x.py']}),
        'candidate_key': compute_candidate_key('Ambiguous task', ['x.py']),
    }
    store_without_created_at(
        db_path,
        user_version=3,
        rows=[task_row(1, status='done', **ambiguous), task_row(2, status='pending', **ambiguous)],
    )
