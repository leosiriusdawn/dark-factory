"""get_tasks(order_by=..., ids=...): the recency order and the explicit member filter.

Both ride the one statement in ``backends/task_rows_sql.py``. These cases
drive the backend and interceptor seams, and the MCP tool, over a real store.
"""

from __future__ import annotations

import contextlib
import sqlite3
from pathlib import Path
from typing import Any

import pytest
from _hermetic_task_stack import HermeticTaskStack, hermetic_task_stack
from shared.project_layout import tasks_db

from fused_memory.backends.task_rows_sql import TaskOrder

pytestmark = [pytest.mark.whole_tree_guard, pytest.mark.medium]


def _stamp(root: str, task_id: str, *, updated_at: str, status: str | None = None) -> None:
    with contextlib.closing(sqlite3.connect(tasks_db(root))) as conn, conn:
        conn.execute(
            'UPDATE tasks SET updated_at = ? WHERE tag = ? AND id = ?',
            (updated_at, 'master', int(task_id)),
        )
        if status is not None:
            conn.execute(
                'UPDATE tasks SET status = ? WHERE tag = ? AND id = ?',
                (status, 'master', int(task_id)),
            )


def _add_edge(root: str, task_id: str, depends_on: str, *, tag: str = 'master') -> None:
    with contextlib.closing(sqlite3.connect(tasks_db(root))) as conn, conn:
        conn.execute(
            'INSERT INTO dependencies (tag, task_id, depends_on) VALUES (?, ?, ?)',
            (tag, int(task_id), int(depends_on)),
        )


# Six tasks by filing order: (updated_at, status). The 2nd and 5th share a timestamp.
_SEED: list[tuple[str, str]] = [
    ('2026-12-03T00:00:00.000Z', 'done'),
    ('2026-12-09T00:00:00.000Z', 'pending'),
    ('2026-12-01T00:00:00.000Z', 'done'),
    ('2026-12-11T00:00:00.000Z', 'done'),
    ('2026-12-09T00:00:00.000Z', 'done'),
    ('2026-12-05T00:00:00.000Z', 'pending'),
]


async def _seed(stack: HermeticTaskStack) -> list[str]:
    """File the six ``_SEED`` tasks and stamp them; their ids in filing order."""
    ids: list[str] = []
    for index, (updated_at, status) in enumerate(_SEED):
        task_id = await stack.file_task(f'order-and-ids seed {index}')
        _stamp(stack.root, task_id, updated_at=updated_at, status=status)
        ids.append(task_id)
    return ids


def _recency(seeded: list[str], among: list[str] | None = None) -> list[str]:
    """``among`` (default all of ``seeded``) most-recently-updated first, ties by descending id."""
    stamps = dict(zip(seeded, (updated_at for updated_at, _ in _SEED), strict=True))
    chosen = seeded if among is None else among
    return sorted(chosen, key=lambda task_id: (stamps[task_id], int(task_id)), reverse=True)


def _ids_of(result: dict[str, Any]) -> list[str]:
    return [str(task['id']) for task in result['tasks']]


def _seams(stack: HermeticTaskStack) -> list[Any]:
    return [stack.backend, stack.interceptor]


# ── backend and interceptor seams ─────────────────────────────────────


@pytest.mark.asyncio
async def test_recency_order_is_most_recently_updated_first_on_both_seams(tmp_path: Path):
    async with hermetic_task_stack(tmp_path) as stack:
        ids = await _seed(stack)

        for seam in _seams(stack):
            recent = await seam.get_tasks(stack.root, order_by=TaskOrder.UPDATED_AT_DESC)
            default = await seam.get_tasks(stack.root)

            assert _ids_of(recent) == _recency(ids)
            assert _ids_of(default) == sorted(ids, key=int)


@pytest.mark.asyncio
@pytest.mark.parametrize(('limit', 'offset'), [(1, 0), (2, 1), (3, 2), (10, 0)])
async def test_a_recency_page_is_the_window_of_the_unpaged_read_on_both_seams(
    tmp_path: Path, limit: int, offset: int,
):
    async with hermetic_task_stack(tmp_path) as stack:
        await _seed(stack)

        for seam in _seams(stack):
            unpaged = (await seam.get_tasks(
                stack.root, statuses=['done'], order_by=TaskOrder.UPDATED_AT_DESC,
            ))['tasks']
            page = await seam.get_task_page(
                stack.root, statuses=['done'], order_by=TaskOrder.UPDATED_AT_DESC,
                limit=limit, offset=offset,
            )

            assert page == {'tasks': unpaged[offset:offset + limit], 'total': len(unpaged)}


@pytest.mark.asyncio
async def test_ids_fetch_exactly_the_known_members_in_ascending_id_on_both_seams(tmp_path: Path):
    async with hermetic_task_stack(tmp_path) as stack:
        ids = await _seed(stack)
        first, second = ids[1], ids[4]

        for seam in _seams(stack):
            result = await seam.get_tasks(
                stack.root, ids=[second, first, '999999', 'abc', ' '],
            )

            assert _ids_of(result) == [first, second]


@pytest.mark.asyncio
async def test_ids_compose_with_statuses_fields_and_recency_on_both_seams(tmp_path: Path):
    async with hermetic_task_stack(tmp_path) as stack:
        ids = await _seed(stack)
        chosen = [ids[0], ids[1], ids[3], ids[4]]
        done_chosen = [task_id for task_id in chosen if _SEED[ids.index(task_id)][1] == 'done']

        for seam in _seams(stack):
            result = await seam.get_tasks(
                stack.root, ids=chosen, statuses=['done'], fields=['id', 'status'],
                order_by=TaskOrder.UPDATED_AT_DESC,
            )

            assert _ids_of(result) == _recency(ids, done_chosen)
            assert all(set(task) == {'id', 'status'} for task in result['tasks'])
            assert {task['status'] for task in result['tasks']} == {'done'}


@pytest.mark.asyncio
async def test_an_empty_ids_list_returns_no_tasks_on_both_seams(tmp_path: Path):
    async with hermetic_task_stack(tmp_path) as stack:
        await _seed(stack)

        for seam in _seams(stack):
            assert await seam.get_tasks(stack.root, ids=[]) == {'tasks': []}
            assert await seam.get_task_page(stack.root, ids=[], limit=5, offset=0) == {
                'tasks': [], 'total': 0,
            }


@pytest.mark.asyncio
async def test_an_ids_read_carries_each_task_its_own_dependencies(tmp_path: Path):
    async with hermetic_task_stack(tmp_path) as stack:
        ids = await _seed(stack)
        _add_edge(stack.root, ids[1], ids[0])
        _add_edge(stack.root, ids[4], ids[2])
        _add_edge(stack.root, ids[4], ids[3])
        _add_edge(stack.root, ids[3], ids[0])
        _add_edge(stack.root, ids[1], '424242', tag='other')

        for seam in _seams(stack):
            result = await seam.get_tasks(
                stack.root, ids=[ids[1], ids[4]], fields=['id', 'dependencies'],
            )

            by_id = {str(task['id']): task['dependencies'] for task in result['tasks']}
            assert {key: sorted(map(int, deps)) for key, deps in by_id.items()} == {
                ids[1]: [int(ids[0])],
                ids[4]: sorted([int(ids[2]), int(ids[3])]),
            }


@pytest.mark.asyncio
async def test_explicit_defaults_equal_omitting_them_on_both_seams(tmp_path: Path):
    async with hermetic_task_stack(tmp_path) as stack:
        await _seed(stack)

        for seam in _seams(stack):
            assert await seam.get_tasks(
                stack.root, ids=None, order_by=TaskOrder.ID,
            ) == await seam.get_tasks(stack.root)
            assert await seam.get_task_page(
                stack.root, ids=None, order_by=TaskOrder.ID, limit=4, offset=1,
            ) == await seam.get_task_page(stack.root, limit=4, offset=1)
