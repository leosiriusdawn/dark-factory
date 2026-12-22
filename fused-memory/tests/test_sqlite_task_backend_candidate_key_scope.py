"""Candidate-key collision classification and the live index scope check (task 9251).

A sibling of ``test_sqlite_task_backend.py``, following the
``test_sqlite_task_backend_atomicity.py`` precedent: its own fixtures, no
imports from other test files.

Two subjects:

* COLLISION CLASSIFICATION (D9).  A ``sqlite3.IntegrityError`` from a write
  becomes ``DuplicateCandidateKeyError`` only when it is a UNIQUE violation
  AND a survivor with the same ``(tag, candidate_key)`` inside
  ``CANDIDATE_KEY_SCOPE_SQL`` exists.  Any other integrity error, including
  a UNIQUE violation with no survivor and a NOT NULL whose message happens to
  name a ``candidate_key`` column, propagates unchanged.
* INDEX SCOPE (D9a).  The live ``ux_tasks_candidate_key`` WHERE clause must
  equal the scope the survivor lookups use, or the backend refuses the store
  at write-connection bring-up.  Narrowing or widening the scope needs a new
  migration.

Schema edits go through stdlib ``sqlite3`` on the store file after a
backend has created it and closed.
"""

from __future__ import annotations

import json
import os
import re
import sqlite3
from collections.abc import AsyncIterator
from pathlib import Path

import pytest
import pytest_asyncio
from shared.project_layout import tasks_db

from fused_memory.backends.sqlite_task_backend import (
    CANDIDATE_KEY_SCOPE_SQL,
    CandidateKeyIndexScopeError,
    SqliteTaskBackend,
)
from fused_memory.backends.task_backend_errors import DuplicateCandidateKeyError

EXPECTED_INDEX_WHERE = f'candidate_key IS NOT NULL AND {CANDIDATE_KEY_SCOPE_SQL}'
FILES = json.dumps({'files': ['src/parser.py']})


@pytest_asyncio.fixture
async def backend() -> AsyncIterator[SqliteTaskBackend]:
    store = SqliteTaskBackend()
    await store.start()
    try:
        yield store
    finally:
        await store.close()


@pytest.fixture
def project_root(tmp_path) -> str:
    return str(tmp_path / 'proj')


def _raw_execute(project_root: str, *statements: str) -> None:
    """Run *statements* on the store file through a plain stdlib connection."""
    conn = sqlite3.connect(tasks_db(project_root))
    try:
        for statement in statements:
            conn.execute(statement)
        conn.commit()
    finally:
        conn.close()


async def _add(backend: SqliteTaskBackend, project_root: str, title: str, tag: str | None = None) -> str:
    result = await backend.add_task(
        project_root=project_root, title=title, metadata=FILES, tag=tag,
    )
    return result['id']


async def _seed_store_with_index(project_root: str, index_sql: str) -> None:
    """A store one backend created and closed, whose ux_tasks_candidate_key is then *index_sql*.

    The store is fully migrated when the seeding backend closes, so the next
    backend to open it runs no migration and reads the replaced index as is.
    """
    seeder = SqliteTaskBackend()
    await seeder.start()
    try:
        await _add(seeder, project_root, 'Seed task')
    finally:
        await seeder.close()
    _raw_execute(project_root, 'DROP INDEX ux_tasks_candidate_key', index_sql)


def _open_descriptors_on(path: Path) -> int:
    """How many of this process's file descriptors resolve to *path*."""
    target = path.resolve()
    count = 0
    for fd in os.listdir('/proc/self/fd'):
        try:
            if Path(os.readlink(f'/proc/self/fd/{fd}')) == target:
                count += 1
        except OSError:
            continue
    return count


# ── collision classification (D9) ────────────────────────────────────────


@pytest.mark.asyncio
async def test_a_same_tag_duplicate_names_its_survivor(backend, project_root):
    """The survivor path: a second add of the same title and files in one tag."""
    first_id = await _add(backend, project_root, 'Fix parser')
    first = await backend.get_task(first_id, project_root=project_root)
    assert first['candidate_key'] is not None

    with pytest.raises(DuplicateCandidateKeyError) as excinfo:
        await _add(backend, project_root, 'Fix parser')

    assert excinfo.value.existing_id == int(first_id)
    assert excinfo.value.existing_status == 'pending'
    assert isinstance(excinfo.value.__cause__, sqlite3.IntegrityError)


@pytest.mark.asyncio
async def test_a_survivorless_unique_violation_on_add_propagates(backend, project_root):
    """A UNIQUE violation with no in-scope survivor in the write's tag is not a duplicate."""
    await _add(backend, project_root, 'Fix parser', tag='alpha')
    _raw_execute(project_root, 'CREATE UNIQUE INDEX ux_probe_cross_tag ON tasks(candidate_key)')

    with pytest.raises(sqlite3.IntegrityError) as excinfo:
        await _add(backend, project_root, 'Fix parser', tag='beta')

    assert not isinstance(excinfo.value, DuplicateCandidateKeyError)
    assert excinfo.value.sqlite_errorname == 'SQLITE_CONSTRAINT_UNIQUE'


@pytest.mark.asyncio
async def test_a_survivorless_unique_violation_on_update_propagates(backend, project_root):
    """update_task's post-UPDATE mapping applies the same rule as add_task's."""
    await _add(backend, project_root, 'Fix parser', tag='alpha')
    beta_id = await _add(backend, project_root, 'Fix lexer', tag='beta')
    _raw_execute(project_root, 'CREATE UNIQUE INDEX ux_probe_cross_tag ON tasks(candidate_key)')

    with pytest.raises(sqlite3.IntegrityError) as excinfo:
        await backend.update_task(beta_id, project_root, tag='beta', title='Fix parser')

    assert not isinstance(excinfo.value, DuplicateCandidateKeyError)
    assert excinfo.value.sqlite_errorname == 'SQLITE_CONSTRAINT_UNIQUE'


@pytest.mark.asyncio
async def test_a_not_null_violation_naming_candidate_key_propagates(backend, project_root):
    """A NOT NULL error whose message names a candidate_key column is not a collision."""
    await _add(backend, project_root, 'Fix parser')
    _raw_execute(
        project_root,
        'CREATE TABLE probe_not_null (candidate_key TEXT NOT NULL)',
        "CREATE TRIGGER probe_trips BEFORE INSERT ON tasks WHEN NEW.title = 'trips not null' "
        'BEGIN INSERT INTO probe_not_null VALUES (NULL); END',
    )

    with pytest.raises(sqlite3.IntegrityError) as excinfo:
        await _add(backend, project_root, 'trips not null')

    assert not isinstance(excinfo.value, DuplicateCandidateKeyError)
    assert excinfo.value.sqlite_errorname == 'SQLITE_CONSTRAINT_NOTNULL'


# ── index scope (D9a) ────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_a_narrowed_index_scope_is_refused_naming_both_clauses(backend, project_root):
    """A live index whose WHERE clause differs from the survivor scope fails closed."""
    await _seed_store_with_index(
        project_root,
        'CREATE UNIQUE INDEX ux_tasks_candidate_key ON tasks(tag, candidate_key) '
        'WHERE candidate_key IS NOT NULL',
    )

    with pytest.raises(CandidateKeyIndexScopeError) as excinfo:
        await backend.get_tasks(project_root)

    message = str(excinfo.value)
    assert 'ux_tasks_candidate_key' in message
    assert "'candidate_key IS NOT NULL'" in message
    assert EXPECTED_INDEX_WHERE in message


@pytest.mark.asyncio
async def test_a_refused_store_leaks_no_connection_and_stays_refused(backend, project_root):
    """A refused bring-up releases its connection and caches nothing, so a retry is refused too."""
    await _seed_store_with_index(
        project_root,
        'CREATE UNIQUE INDEX ux_tasks_candidate_key ON tasks(tag, candidate_key) '
        'WHERE candidate_key IS NOT NULL',
    )
    db_path = tasks_db(project_root)
    assert _open_descriptors_on(db_path) == 0

    with pytest.raises(CandidateKeyIndexScopeError):
        await backend.get_tasks(project_root)
    assert _open_descriptors_on(db_path) == 0

    with pytest.raises(CandidateKeyIndexScopeError):
        await backend.get_tasks(project_root)
    assert _open_descriptors_on(db_path) == 0


@pytest.mark.asyncio
async def test_an_index_scope_split_across_lines_is_accepted(backend, project_root):
    """Whitespace in the stored CREATE INDEX text is not a scope difference."""
    await _seed_store_with_index(
        project_root,
        'CREATE UNIQUE INDEX ux_tasks_candidate_key\n'
        '            ON tasks (tag, candidate_key)\n'
        '            WHERE candidate_key IS NOT NULL\n'
        f'              AND   {CANDIDATE_KEY_SCOPE_SQL}\n',
    )

    result = await backend.get_tasks(project_root)

    assert [task['title'] for task in result['tasks']] == ['Seed task']


@pytest.mark.asyncio
async def test_a_freshly_migrated_index_carries_the_scope_constant(backend, project_root):
    """CI guard: changing CANDIDATE_KEY_SCOPE_SQL without a new migration fails here."""
    await _add(backend, project_root, 'Fix parser')

    conn = sqlite3.connect(tasks_db(project_root))
    try:
        row = conn.execute(
            "SELECT sql FROM sqlite_master WHERE type = 'index' AND name = 'ux_tasks_candidate_key'"
        ).fetchone()
    finally:
        conn.close()

    assert row is not None
    where = re.split(r'\bWHERE\b', row[0], maxsplit=1, flags=re.IGNORECASE)[1]
    assert ' '.join(where.split()) == EXPECTED_INDEX_WHERE
