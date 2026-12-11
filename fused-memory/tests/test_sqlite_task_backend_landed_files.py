"""``SqliteTaskBackend``'s landed-files index (PRD C5): the v8 table, its writes and its reads."""

from __future__ import annotations

import contextlib
import json
import sqlite3
from collections.abc import AsyncIterator
from pathlib import Path

import pytest
from _out_of_band_task_writes import write_task_out_of_band
from _task_store_shapes import store_before_landed_files, store_held_at_v3, task_row
from shared.project_layout import tasks_db

from fused_memory.backends.landed_files_index import (
    LandedFilesQuery,
    Landing,
    MergedCompletion,
    parse_landed_files_query,
)
from fused_memory.backends.sqlite_task_backend import _LANDED_FILES_STATE_SQL, SqliteTaskBackend
from fused_memory.config.schema import TaskmasterConfig

pytestmark = pytest.mark.medium

SHA = 'c' * 40
SHA_LATER = 'd' * 40
LANDED_AT = '2026-12-01T08:00:00.000Z'
LANDED_LATER = '2026-12-03T08:00:00.000Z'
EMPTY_REPLY = {'indexed_through': None, 'unindexed_merged_tasks': 0, 'tasks': [], 'omitted': 0}


@contextlib.asynccontextmanager
async def _backend(tmp_path: Path) -> AsyncIterator[SqliteTaskBackend]:
    """A started backend whose residual-duplicate escalations are dropped, never filed."""
    backend = SqliteTaskBackend(
        TaskmasterConfig(project_root=str(tmp_path)),
        residual_dup_escalation_cb=lambda _root, _groups: None,
    )
    await backend.start()
    try:
        yield backend
    finally:
        await backend.close()


def _root(tmp_path: Path) -> str:
    return str(tmp_path / 'proj')


def _schema(db_path: Path) -> tuple[int, list[tuple[str, str, int]], list[list[str]]]:
    """(user_version, task_landed_files columns as (name, type, notnull), its index column lists)."""
    with contextlib.closing(sqlite3.connect(db_path)) as conn:
        version = conn.execute('PRAGMA user_version').fetchone()[0]
        columns = [
            (name, declared, notnull)
            for _cid, name, declared, notnull, _default, _pk in conn.execute(
                'PRAGMA table_info(task_landed_files)'
            )
        ]
        indexes = [
            [info[2] for info in conn.execute(f"PRAGMA index_info('{index[1]}')")]
            for index in conn.execute('PRAGMA index_list(task_landed_files)')
        ]
    return version, columns, indexes


def _landings_schema(db_path: Path) -> tuple[list[tuple[str, str, int]], list[str]]:
    """task_landings columns as (name, type, notnull), and its primary-key columns in key order."""
    with contextlib.closing(sqlite3.connect(db_path)) as conn:
        info = list(conn.execute('PRAGMA table_info(task_landings)'))
    columns = [(name, declared, notnull) for _cid, name, declared, notnull, _default, _pk in info]
    key = [name for _cid, name, _type, _notnull, _default, pk in sorted(info, key=lambda c: c[5]) if pk]
    return columns, key


def _landing_rows(db_path: Path) -> set[tuple[int, str, str]]:
    with contextlib.closing(sqlite3.connect(db_path)) as conn:
        return set(conn.execute('SELECT task_id, commit_sha, landed_at FROM task_landings'))


def _landed_rows(db_path: Path) -> set[tuple[int, str, str, str]]:
    with contextlib.closing(sqlite3.connect(db_path)) as conn:
        return set(conn.execute('SELECT task_id, path, commit_sha, landed_at FROM task_landed_files'))


EXPECTED_COLUMNS = [
    ('task_id', 'INTEGER', 1),
    ('path', 'TEXT', 1),
    ('commit_sha', 'TEXT', 1),
    ('landed_at', 'TEXT', 1),
]

EXPECTED_LANDINGS_SCHEMA = (
    [('task_id', 'INTEGER', 1), ('commit_sha', 'TEXT', 1), ('landed_at', 'TEXT', 1)],
    ['task_id', 'commit_sha'],
)


def _query(paths: list[str], *, since: str | None = None) -> LandedFilesQuery:
    return parse_landed_files_query(paths=paths, since=since)


async def _merged_task(backend: SqliteTaskBackend, root: str, title: str, commit: str = SHA) -> int:
    task_id = (await backend.add_task(project_root=root, title=title))['id']
    write_task_out_of_band(
        root, task_id, status='done',
        metadata=json.dumps({'done_provenance': {'kind': 'merged', 'commit': commit}}),
    )
    return int(task_id)


class TestSchemaLadder:
    @pytest.mark.asyncio
    async def test_a_fresh_store_lands_at_v8_with_the_table(self, tmp_path):
        async with _backend(tmp_path) as backend:
            await backend.get_tasks(project_root=_root(tmp_path))

        version, columns, indexes = _schema(tasks_db(_root(tmp_path)))
        assert version == 8
        assert columns == EXPECTED_COLUMNS
        assert ['path', 'landed_at'] in indexes
        assert _landings_schema(tasks_db(_root(tmp_path))) == EXPECTED_LANDINGS_SCHEMA

    @pytest.mark.asyncio
    async def test_a_v7_store_opens_to_v8_with_its_rows_intact(self, tmp_path):
        db_path = tasks_db(_root(tmp_path))
        store_before_landed_files(db_path, user_version=7, rows=[task_row(1)])

        async with _backend(tmp_path) as backend:
            tasks = await backend.get_tasks(project_root=_root(tmp_path))

        assert [task['id'] for task in tasks['tasks']] == ['1']
        version, columns, _ = _schema(db_path)
        assert (version, columns) == (8, EXPECTED_COLUMNS)
        assert _landings_schema(db_path) == EXPECTED_LANDINGS_SCHEMA

    @pytest.mark.asyncio
    async def test_the_unindexed_count_reads_an_index_not_every_done_tasks_metadata(self, tmp_path):
        db_path = tasks_db(_root(tmp_path))
        store_before_landed_files(db_path, user_version=7, rows=[task_row(1)])

        async with _backend(tmp_path) as backend:
            await backend.get_tasks(project_root=_root(tmp_path))

        with contextlib.closing(sqlite3.connect(db_path)) as conn:
            plan = [
                row[3]
                for row in conn.execute(f'EXPLAIN QUERY PLAN {_LANDED_FILES_STATE_SQL}', ('master',))
            ]
        task_scans = [step for step in plan if ' tasks ' in f'{step} ']
        assert task_scans == [
            'SEARCH tasks USING COVERING INDEX ix_tasks_done_provenance '
            '(tag=? AND status=? AND <expr>=?)'
        ]

    @pytest.mark.asyncio
    async def test_a_store_held_at_v3_gains_the_table_unstamped(self, tmp_path):
        root = _root(tmp_path)
        db_path = tasks_db(root)
        store_held_at_v3(db_path)
        landing = Landing(task_id=1, commit_sha=SHA, landed_at=LANDED_AT, paths=('a.py',))

        async with _backend(tmp_path) as backend:
            written = await backend.record_landed_files(root, landing)
            reply = await backend.find_tasks_by_landed_files(root, _query(['a.py']))

        version, columns, _ = _schema(db_path)
        assert (version, columns) == (3, EXPECTED_COLUMNS)
        assert _landings_schema(db_path) == EXPECTED_LANDINGS_SCHEMA
        assert written == 1
        assert [task['task_id'] for task in reply['tasks']] == ['1']


class TestIndexReadsAndWrites:
    @pytest.mark.asyncio
    async def test_an_empty_index_with_no_merged_task_says_so(self, tmp_path):
        root = _root(tmp_path)
        async with _backend(tmp_path) as backend:
            await backend.add_task(project_root=root, title='open')
            reply = await backend.find_tasks_by_landed_files(root, _query(['a.py']))
            unindexed = await backend.unindexed_merged_completions(root)

        assert reply == EMPTY_REPLY
        assert unindexed == []

    @pytest.mark.asyncio
    async def test_a_merged_task_without_rows_is_unindexed(self, tmp_path):
        root = _root(tmp_path)
        async with _backend(tmp_path) as backend:
            merged = await _merged_task(backend, root, 'merged')
            found = (await backend.add_task(project_root=root, title='found'))['id']
            write_task_out_of_band(
                root, found, status='done',
                metadata=json.dumps({'done_provenance': {'kind': 'found_on_main', 'commit': SHA}}),
            )
            pending = (await backend.add_task(project_root=root, title='pending'))['id']
            write_task_out_of_band(
                root, pending,
                metadata=json.dumps({'done_provenance': {'kind': 'merged', 'commit': SHA}}),
            )
            malformed = (await backend.add_task(project_root=root, title='malformed'))['id']
            write_task_out_of_band(root, malformed, status='done', metadata='{not json')

            reply = await backend.find_tasks_by_landed_files(root, _query(['a.py']))
            unindexed = await backend.unindexed_merged_completions(root)

        assert reply['unindexed_merged_tasks'] == 1
        assert unindexed == [MergedCompletion(task_id=merged, commit=SHA)]

    @pytest.mark.asyncio
    async def test_recording_a_landing_indexes_the_task_once(self, tmp_path):
        root = _root(tmp_path)
        async with _backend(tmp_path) as backend:
            task_id = await _merged_task(backend, root, 'Ship a and b')
            landing = Landing(
                task_id=task_id, commit_sha=SHA, landed_at=LANDED_AT, paths=('a.py', 'b.py'),
            )
            first = await backend.record_landed_files(root, landing)
            again = await backend.record_landed_files(root, landing)
            reply = await backend.find_tasks_by_landed_files(root, _query(['b.py', 'z.py']))
            unindexed = await backend.unindexed_merged_completions(root)

        assert (first, again) == (2, 0)
        assert unindexed == []
        assert reply['unindexed_merged_tasks'] == 0
        assert reply['indexed_through'] == LANDED_AT
        assert reply['omitted'] == 0
        [entry] = reply['tasks']
        assert entry['task_id'] == str(task_id)
        assert (entry['title'], entry['status']) == ('Ship a and b', 'done')
        assert (entry['commit'], entry['landed_at']) == (SHA, LANDED_AT)
        assert entry['matched_paths'] == ['b.py']

    @pytest.mark.asyncio
    async def test_since_after_the_landing_excludes_it(self, tmp_path):
        root = _root(tmp_path)
        async with _backend(tmp_path) as backend:
            task_id = await _merged_task(backend, root, 'merged')
            await backend.record_landed_files(
                root, Landing(task_id=task_id, commit_sha=SHA, landed_at=LANDED_AT, paths=('a.py',)),
            )
            reply = await backend.find_tasks_by_landed_files(
                root, _query(['a.py'], since='2026-12-02T00:00:00Z'),
            )

        assert reply['tasks'] == []
        assert reply['indexed_through'] == LANDED_AT

    @pytest.mark.asyncio
    async def test_a_second_landing_keeps_both_and_reports_the_later(self, tmp_path):
        root = _root(tmp_path)
        async with _backend(tmp_path) as backend:
            task_id = await _merged_task(backend, root, 'merged twice', commit=SHA_LATER)
            for commit, landed_at in ((SHA, LANDED_AT), (SHA_LATER, LANDED_LATER)):
                await backend.record_landed_files(
                    root,
                    Landing(task_id=task_id, commit_sha=commit, landed_at=landed_at, paths=('a.py',)),
                )
            reply = await backend.find_tasks_by_landed_files(root, _query(['a.py']))

        assert _landed_rows(tasks_db(root)) == {
            (task_id, 'a.py', SHA, LANDED_AT),
            (task_id, 'a.py', SHA_LATER, LANDED_LATER),
        }
        [entry] = reply['tasks']
        assert (entry['commit'], entry['landed_at']) == (SHA_LATER, LANDED_LATER)
        assert entry['score'] == pytest.approx(1.0)
        assert reply['indexed_through'] == LANDED_LATER

    @pytest.mark.asyncio
    async def test_an_empty_landing_is_a_recorded_landing(self, tmp_path):
        root = _root(tmp_path)
        async with _backend(tmp_path) as backend:
            task_id = await _merged_task(backend, root, 'already on main')
            landing = Landing(task_id=task_id, commit_sha=SHA, landed_at=LANDED_AT, paths=())
            written = await backend.record_landed_files(root, landing)
            again = await backend.record_landed_files(root, landing)
            unindexed = await backend.unindexed_merged_completions(root)
            reply = await backend.find_tasks_by_landed_files(root, _query(['a.py']))

        assert (written, again) == (0, 0)
        assert unindexed == []
        assert reply['unindexed_merged_tasks'] == 0
        assert reply['indexed_through'] == LANDED_AT
        assert reply['tasks'] == []
        assert _landed_rows(tasks_db(root)) == set()
        assert _landing_rows(tasks_db(root)) == {(task_id, SHA, LANDED_AT)}

    @pytest.mark.asyncio
    async def test_unindexed_is_keyed_on_the_completions_own_commit(self, tmp_path):
        root = _root(tmp_path)
        async with _backend(tmp_path) as backend:
            task_id = await _merged_task(backend, root, 'merged again', commit=SHA_LATER)
            await backend.record_landed_files(
                root, Landing(task_id=task_id, commit_sha=SHA, landed_at=LANDED_AT, paths=('a.py',)),
            )
            unindexed_before = await backend.unindexed_merged_completions(root)
            count_before = (await backend.find_tasks_by_landed_files(root, _query(['a.py'])))[
                'unindexed_merged_tasks'
            ]
            await backend.record_landed_files(
                root,
                Landing(task_id=task_id, commit_sha=SHA_LATER, landed_at=LANDED_LATER, paths=('a.py',)),
            )
            unindexed_after = await backend.unindexed_merged_completions(root)

        assert unindexed_before == [MergedCompletion(task_id=task_id, commit=SHA_LATER)]
        assert count_before == 1
        assert unindexed_after == []

    @pytest.mark.asyncio
    async def test_indexed_through_is_the_latest_landing_empty_or_not(self, tmp_path):
        root = _root(tmp_path)
        async with _backend(tmp_path) as backend:
            task_id = await _merged_task(backend, root, 'merged twice', commit=SHA_LATER)
            await backend.record_landed_files(
                root, Landing(task_id=task_id, commit_sha=SHA, landed_at=LANDED_AT, paths=('a.py',)),
            )
            await backend.record_landed_files(
                root, Landing(task_id=task_id, commit_sha=SHA_LATER, landed_at=LANDED_LATER, paths=()),
            )
            reply = await backend.find_tasks_by_landed_files(root, _query(['a.py']))

        assert reply['indexed_through'] == LANDED_LATER
