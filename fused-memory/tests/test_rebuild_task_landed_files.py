"""``scripts/rebuild_task_landed_files.py``: fill the landed-files rows merged done tasks lack (PRD C5)."""

from __future__ import annotations

import asyncio
import contextlib
import json
import sqlite3
from collections.abc import AsyncIterator
from dataclasses import dataclass
from pathlib import Path

import pytest
from _fm_git_repos import _init_git_repo
from _fm_helpers import load_script_module, make_zero_byte_task_store
from _merged_branch_repo import first_parent_diff, merge_already_on_main, merge_branch_writing
from _out_of_band_task_writes import write_task_out_of_band
from shared.git_async import run_git
from shared.project_layout import tasks_db

from fused_memory.backends.landed_files_index import parse_landed_files_query
from fused_memory.backends.sqlite_task_backend import SqliteTaskBackend
from fused_memory.config.schema import TaskmasterConfig
from fused_memory.middleware.landed_files_writer import read_landing
from fused_memory.utils.target_store_preflight import TargetStoreUnpopulated

pytestmark = pytest.mark.medium

SCRIPT = Path(__file__).resolve().parent.parent / 'scripts' / 'rebuild_task_landed_files.py'
ABSENT_COMMIT = 'deadbeef' * 5


def _script():
    return load_script_module(SCRIPT)


@dataclass(frozen=True)
class Seeded:
    root: str
    a: int
    b: int
    c: int
    d: int | None
    e: int
    ma: str
    mb: str
    me: str




@contextlib.asynccontextmanager
async def _backend(root: str) -> AsyncIterator[SqliteTaskBackend]:
    backend = SqliteTaskBackend(TaskmasterConfig(project_root=root))
    await backend.start()
    try:
        yield backend
    finally:
        await backend.close()


async def _closed(backend: SqliteTaskBackend, root: str, title: str, kind: str, commit: str) -> int:
    task_id = (await backend.add_task(project_root=root, title=title))['id']
    write_task_out_of_band(
        root, task_id, status='done',
        metadata=json.dumps({'done_provenance': {'kind': kind, 'commit': commit, 'note': title}}),
    )
    return int(task_id)


async def _seed(tmp_path: Path, *, with_unreadable: bool) -> Seeded:
    """A: merged, no rows. B: merged, indexed. C: found_on_main over A's merge. D: merged over an absent sha.

    E: merged, no rows, over a merge whose change reached main first (it changed no file).
    """
    repo = tmp_path / 'project'
    _init_git_repo(repo)
    root = str(repo.resolve())
    ma = merge_branch_writing(repo, 'task/a', ['a/one.py', 'a/two.py'])
    mb = merge_branch_writing(repo, 'task/b', ['b/one.py'])
    me = merge_already_on_main(repo, 'task/e', 'e.py')
    async with _backend(root) as backend:
        a = await _closed(backend, root, 'A', 'merged', ma)
        b = await _closed(backend, root, 'B', 'merged', mb)
        await backend.record_landed_files(root, await read_landing(root, b, mb, git_runner=run_git))
        c = await _closed(backend, root, 'C', 'found_on_main', ma)
        d = await _closed(backend, root, 'D', 'merged', ABSENT_COMMIT) if with_unreadable else None
        e = await _closed(backend, root, 'E', 'merged', me)
    return Seeded(root, a, b, c, d, e, ma, mb, me)


def _rows_by_task(root: str) -> dict[int, list[str]]:
    rows: dict[int, list[str]] = {}
    with contextlib.closing(sqlite3.connect(tasks_db(root))) as conn:
        for task_id, path in conn.execute('SELECT task_id, path FROM task_landed_files ORDER BY path'):
            rows.setdefault(task_id, []).append(path)
    return rows


async def _unindexed(root: str) -> int:
    async with _backend(root) as backend:
        reply = await backend.find_tasks_by_landed_files(root, parse_landed_files_query(paths=['x']))
    return reply['unindexed_merged_tasks']


def _run_main(capsys, *argv: str) -> tuple[int, dict]:
    code = _script().main(list(argv))
    return code, json.loads(capsys.readouterr().out)


@pytest.mark.asyncio
async def test_a_dry_run_previews_every_unindexed_landing_and_writes_nothing(tmp_path):
    seeded = await _seed(tmp_path, with_unreadable=True)

    async with _backend(seeded.root) as backend:
        report = await _script().rebuild_landed_files(
            backend, seeded.root, apply=False, git_runner=run_git,
        )

    assert report['apply'] is False
    assert report['unindexed_before'] == 3
    assert report['empty'] == [{'task_id': seeded.e, 'commit': seeded.me}]
    [indexed] = report['indexed']
    assert (indexed['task_id'], indexed['commit']) == (seeded.a, seeded.ma)
    assert sorted(indexed['paths']) == first_parent_diff(seeded.root, seeded.ma)
    assert report['rows_written'] == 0
    [failure] = report['failures']
    assert (failure['task_id'], failure['commit']) == (seeded.d, ABSENT_COMMIT)
    assert ABSENT_COMMIT in failure['reason']
    assert await _unindexed(seeded.root) == 3


def test_apply_fills_the_missing_rows_and_exits_1_on_an_unreadable_landing(tmp_path, capsys):
    seeded = asyncio.run(_seed(tmp_path, with_unreadable=True))
    b_rows_before = _rows_by_task(seeded.root)[seeded.b]

    code, report = _run_main(capsys, '--project-root', seeded.root, '--apply')

    rows = _rows_by_task(seeded.root)
    assert code == 1
    assert rows[seeded.a] == first_parent_diff(seeded.root, seeded.ma)
    assert rows[seeded.b] == b_rows_before
    assert seeded.c not in rows and seeded.d not in rows
    assert report['rows_written'] == len(rows[seeded.a])
    assert [failure['task_id'] for failure in report['failures']] == [seeded.d]
    assert asyncio.run(_unindexed(seeded.root)) == 1

    code, again = _run_main(capsys, '--project-root', seeded.root, '--apply')

    assert code == 1
    assert again['indexed'] == []
    assert again['rows_written'] == 0


def test_apply_exits_0_when_every_landing_is_readable(tmp_path, capsys):
    seeded = asyncio.run(_seed(tmp_path, with_unreadable=False))

    code, report = _run_main(capsys, '--project-root', seeded.root, '--apply')

    assert code == 0
    assert report['failures'] == []
    assert [entry['task_id'] for entry in report['indexed']] == [seeded.a]
    assert report['empty'] == [{'task_id': seeded.e, 'commit': seeded.me}]
    assert asyncio.run(_unindexed(seeded.root)) == 0
    assert seeded.e not in _rows_by_task(seeded.root)

    code, again = _run_main(capsys, '--project-root', seeded.root, '--apply')

    assert code == 0
    assert again['unindexed_before'] == 0
    assert (again['indexed'], again['empty']) == ([], [])


def test_a_zero_byte_store_is_refused_before_a_backend_is_built(tmp_path):
    db = make_zero_byte_task_store(tmp_path)

    with pytest.raises(TargetStoreUnpopulated):
        _script().main(['--project-root', str(tmp_path), '--apply'])

    assert db.stat().st_size == 0
    assert list(db.parent.iterdir()) == [db]


def test_a_missing_store_is_refused_before_a_backend_is_built(tmp_path):
    with pytest.raises(TargetStoreUnpopulated):
        _script().main(['--project-root', str(tmp_path)])

    assert not tasks_db(tmp_path).exists()
