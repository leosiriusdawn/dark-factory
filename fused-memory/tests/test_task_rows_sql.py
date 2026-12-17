"""task_rows_sql: the one SQLite statement behind get_tasks and get_task_page.

Every case runs the built statement on a plain sqlite3 connection over a real
store file, whose schema and migrations a real ``SqliteTaskBackend`` created.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import sqlite3
import subprocess
from pathlib import Path
from typing import Any

import pytest
from _task_store_shapes import CREATED_AT_COLUMNS, store_without_created_at
from shared.project_layout import tasks_db
from shared.task_store_schema import TASK_STORE_DDL

from fused_memory.backends.sqlite_task_backend import SqliteTaskBackend
from fused_memory.backends.task_projection import parse_task_projection
from fused_memory.backends.task_rows_sql import (
    SQLITE_INTEGER_MAX,
    TASK_COLUMNS,
    InvalidTaskOrder,
    TaskOrder,
    TaskWindow,
    metadata_object_doc,
    parse_task_order,
    task_rows_query,
)
from fused_memory.config.schema import TaskmasterConfig

pytestmark = [pytest.mark.whole_tree_guard, pytest.mark.medium]

_ROW_TO_TASK_COLUMNS = frozenset({*TASK_COLUMNS, 'metadata'})

_EDGE_VALUES_TEXT = (
    '{"flag": true, "off": false, "nothing": null,'
    ' "nested": {"a": [1, {"b": "c"}], "d": {}},'
    ' "quoted": "she said \\"hi\\" \\u00e9 ☃",'
    ' "real": 0.12345678901234568, "negzero": -0.0, "huge": 1e300,'
    ' "bigint": 12345678901234567890, "unrequested": "x"}'
)
_EDGE_KEYS = (
    'flag', 'off', 'nothing', 'nested', 'quoted', 'real', 'negzero', 'huge',
    'bigint', 'absent',
)


def _canonical(value: Any) -> str:
    return json.dumps(value, sort_keys=True)


async def _create_store(root: str) -> None:
    backend = SqliteTaskBackend(TaskmasterConfig(project_root=root))
    await backend.start()
    try:
        await backend.add_task(
            project_root=root, title='schema seed', description='creates the store',
        )
    finally:
        await backend.close()


@pytest.fixture
def root(tmp_path: Path) -> str:
    """A migrated, empty store: the schema seed row is deleted after creation."""
    project = tmp_path / 'project'
    project.mkdir()
    subprocess.run(['git', 'init', '-q', str(project)], check=True, capture_output=True)
    resolved = str(project.resolve())
    asyncio.run(_create_store(resolved))
    with contextlib.closing(sqlite3.connect(tasks_db(resolved))) as conn, conn:
        conn.execute('DELETE FROM tasks')
    return resolved


def _put(
    root: str,
    task_id: int,
    *,
    status: str = 'pending',
    metadata: str | None = None,
    created_at: str | None = None,
    created_at_source: str | None = None,
    tag: str = 'master',
    updated_at: str = '2026-12-05T00:00:00Z',
) -> None:
    with contextlib.closing(sqlite3.connect(tasks_db(root))) as conn, conn:
        conn.execute(
            'INSERT INTO tasks (tag, id, title, status, metadata, updated_at,'
            ' created_at, created_at_source)'
            ' VALUES (?, ?, ?, ?, ?, ?, ?, ?)',
            (
                tag, task_id, f'task {task_id}', status, metadata, updated_at,
                created_at, created_at_source,
            ),
        )


def _run(root: str, **query_args: Any) -> list[sqlite3.Row]:
    defaults = {'tag': 'master', 'statuses': None, 'projection': None, 'window': None}
    query = task_rows_query(**{**defaults, **query_args})
    with contextlib.closing(sqlite3.connect(tasks_db(root))) as conn:
        conn.row_factory = sqlite3.Row
        return conn.execute(query.sql, query.params).fetchall()


def _only(rows: list[sqlite3.Row]) -> sqlite3.Row:
    assert len(rows) == 1
    return rows[0]


# ── (a) metadata keys projected in SQL, values exact ──────────────────


def test_requested_metadata_keys_present_are_projected_with_exact_values(root):
    _put(root, 1, metadata=_EDGE_VALUES_TEXT)
    projection = parse_task_projection(['id', *(f'metadata.{key}' for key in _EDGE_KEYS)])

    row = _only(_run(root, projection=projection))

    stored = json.loads(_EDGE_VALUES_TEXT)
    expected = {key: stored[key] for key in _EDGE_KEYS if key in stored}
    assert _canonical(json.loads(row['metadata'])) == _canonical(expected)


def test_a_row_without_any_requested_key_projects_an_empty_object(root):
    _put(root, 1, metadata='{"other": 1}')

    row = _only(_run(root, projection=parse_task_projection(['metadata.prd_path'])))

    assert json.loads(row['metadata']) == {}


# ── (b) no metadata requested ─────────────────────────────────────────


def test_a_projection_naming_no_metadata_selects_null(root):
    _put(root, 1, metadata=_EDGE_VALUES_TEXT)

    row = _only(_run(root, projection=parse_task_projection(['id', 'status'])))

    assert row['metadata'] is None


# ── (c) whole metadata passes through ─────────────────────────────────


@pytest.mark.parametrize('fields', [None, ['metadata'], ['id', 'metadata', 'metadata.flag']])
def test_no_projection_or_whole_metadata_passes_the_stored_text_through(root, fields):
    _put(root, 1, metadata=_EDGE_VALUES_TEXT)

    row = _only(_run(root, projection=parse_task_projection(fields)))

    assert row['metadata'] == _EDGE_VALUES_TEXT


# ── (d) and (e) what SQL cannot project exactly is handed back raw ────


@pytest.mark.parametrize('stored', ['not json {', '[1, 2]', '"s"', None, ''])
def test_malformed_or_non_object_metadata_is_returned_unchanged(root, stored):
    _put(root, 1, metadata=stored)

    row = _only(_run(root, projection=parse_task_projection(['metadata.prd_path'])))

    assert row['metadata'] == stored


def test_a_duplicated_requested_key_hands_the_stored_text_back(root):
    stored = '{"prd_path": "a", "prd_path": "b"}'
    _put(root, 1, metadata=stored)

    row = _only(_run(root, projection=parse_task_projection(['metadata.prd_path'])))

    assert row['metadata'] == stored


def test_a_duplicated_unrequested_key_still_projects_in_sql(root):
    _put(root, 1, metadata='{"prd_path": "a", "other": 1, "other": 2}')

    row = _only(_run(root, projection=parse_task_projection(['metadata.prd_path'])))

    assert json.loads(row['metadata']) == {'prd_path': 'a'}


# ── (f) filtering, ordering, columns ──────────────────────────────────


def test_statuses_filter_and_rows_come_back_in_ascending_id_order(root):
    for task_id, status in [(5, 'done'), (2, 'pending'), (9, 'cancelled'), (3, 'done')]:
        _put(root, task_id, status=status)
    _put(root, 4, status='done', tag='other')

    filtered = _run(root, statuses=['done', 'pending'])
    everything = _run(root)

    assert [row['id'] for row in filtered] == [2, 3, 5]
    assert [row['id'] for row in everything] == [2, 3, 5, 9]


def test_task_columns_are_the_store_ddl_columns_but_metadata():
    with contextlib.closing(sqlite3.connect(':memory:')) as conn:
        conn.executescript(TASK_STORE_DDL)
        ddl_columns = [row[1] for row in conn.execute('PRAGMA table_info(tasks)')]
    selectable = tuple(column for column in ddl_columns if column != 'metadata')

    assert selectable == TASK_COLUMNS


def test_every_row_carries_every_column_row_to_task_reads(root):
    _put(root, 1, created_at='2026-12-01T00:00:00.000Z', created_at_source='stamped')
    _put(root, 2)

    for projection in (None, parse_task_projection(['id']), parse_task_projection(['metadata.x'])):
        stamped, unstamped = _run(root, projection=projection)
        assert set(stamped.keys()) >= _ROW_TO_TASK_COLUMNS
        assert (stamped['created_at'], stamped['created_at_source']) == (
            '2026-12-01T00:00:00.000Z', 'stamped',
        )
        assert (unstamped['created_at'], unstamped['created_at_source']) == (None, None)


@pytest.mark.parametrize('window', [None, TaskWindow(limit=5, offset=0)])
def test_a_store_without_the_created_at_pair_is_read_through_the_columns_it_has(tmp_path, window):
    db_path = tmp_path / 'tasks.db'
    store_without_created_at(
        db_path, user_version=6,
        rows=[{'id': 1, 'title': 't', 'status': 'pending', 'updated_at': 'u'}],
    )
    columns = tuple(column for column in TASK_COLUMNS if column not in CREATED_AT_COLUMNS)
    query = task_rows_query(
        tag='master', statuses=None, projection=None, window=window, columns=columns,
    )

    with contextlib.closing(sqlite3.connect(db_path)) as conn:
        conn.row_factory = sqlite3.Row
        (row,) = conn.execute(query.sql, query.params).fetchall()

    assert row['id'] == 1
    assert not set(CREATED_AT_COLUMNS) & set(row.keys())


def test_statuses_are_bound_parameters_not_sql_text(root):
    hostile = "done') OR 1=1 --"
    _put(root, 1, status='done')

    query = task_rows_query(tag='master', statuses=[hostile], projection=None, window=None)

    assert hostile not in query.sql
    assert _run(root, statuses=[hostile]) == []


def test_metadata_keys_are_bound_parameters_not_sql_text(root):
    query = task_rows_query(
        tag='master', statuses=None,
        projection=parse_task_projection(['metadata.distinctive_key_name']), window=None,
    )

    assert 'distinctive_key_name' not in query.sql


def test_metadata_object_doc_yields_the_column_only_for_a_json_object(root):
    cases = {1: '{"a": 1}', 2: '[1]', 3: 'nope {', 4: None, 5: '"s"'}
    for task_id, stored in cases.items():
        _put(root, task_id, metadata=stored)

    with contextlib.closing(sqlite3.connect(tasks_db(root))) as conn:
        docs = dict(conn.execute(
            f'SELECT id, {metadata_object_doc("metadata")} FROM tasks ORDER BY id',
        ).fetchall())

    assert docs == {1: '{"a": 1}', 2: None, 3: None, 4: None, 5: None}


# ── (g) the window ────────────────────────────────────────────────────


@pytest.mark.parametrize(('limit', 'offset'), [(1, 0), (3, 2), (10, 0), (2, 7)])
def test_a_window_is_the_slice_of_the_filtered_id_ordered_population(root, limit, offset):
    for task_id in range(1, 13):
        _put(root, task_id, status='done' if task_id % 3 else 'pending')
    population = [row['id'] for row in _run(root, statuses=['done'])]

    rows = _run(root, statuses=['done'], window=TaskWindow(limit=limit, offset=offset))

    assert [row['id'] for row in rows] == population[offset:offset + limit]
    assert {row['total'] for row in rows} == {len(population)}


def test_a_window_past_the_end_yields_one_total_row_with_null_id(root):
    for task_id in range(1, 4):
        _put(root, task_id)

    row = _only(_run(root, window=TaskWindow(limit=5, offset=3)))

    assert row['id'] is None
    assert row['total'] == 3


def test_a_windowed_row_projects_metadata_like_an_unwindowed_one(root):
    _put(root, 1, metadata=_EDGE_VALUES_TEXT)
    _put(root, 2, metadata='not json {')
    projection = parse_task_projection(['metadata.flag', 'metadata.real'])

    unwindowed = _run(root, projection=projection)
    windowed = _run(root, projection=projection, window=TaskWindow(limit=2, offset=0))

    assert [row['metadata'] for row in windowed] == [row['metadata'] for row in unwindowed]
    assert all(set(row.keys()) >= _ROW_TO_TASK_COLUMNS for row in windowed)


# ── (h) argument validation ───────────────────────────────────────────


@pytest.mark.parametrize(
    ('limit', 'offset', 'field', 'value'),
    [
        (0, 0, 'limit', '0'),
        (-1, 0, 'limit', '-1'),
        (1, -1, 'offset', '-1'),
        (True, 0, 'limit', 'True'),
        (1, False, 'offset', 'False'),
        ('5', 0, 'limit', "'5'"),
        (1, 2.0, 'offset', '2.0'),
        (None, 0, 'limit', 'None'),
        (SQLITE_INTEGER_MAX + 1, 0, 'limit', str(SQLITE_INTEGER_MAX + 1)),
        (1, SQLITE_INTEGER_MAX + 1, 'offset', str(SQLITE_INTEGER_MAX + 1)),
    ],
)
def test_task_window_rejects_an_invalid_field_naming_it_and_its_value(limit, offset, field, value):
    with pytest.raises(ValueError) as caught:
        TaskWindow(limit=limit, offset=offset)

    assert field in str(caught.value)
    assert value in str(caught.value)


def test_the_largest_window_binds(root):
    for task_id in (1, 2):
        _put(root, task_id)

    whole = _run(root, window=TaskWindow(limit=SQLITE_INTEGER_MAX, offset=0))
    beyond = _only(_run(root, window=TaskWindow(limit=1, offset=SQLITE_INTEGER_MAX)))

    assert [row['id'] for row in whole] == [1, 2]
    assert (beyond['id'], beyond['total']) == (None, 2)


def test_an_empty_statuses_list_is_rejected():
    with pytest.raises(ValueError, match='statuses'):
        task_rows_query(tag='master', statuses=[], projection=None, window=None)


# ── (i) ordering ──────────────────────────────────────────────────────


def test_parse_task_order_maps_the_wire_values_to_members():
    assert parse_task_order(None) is TaskOrder.ID
    assert parse_task_order('id') is TaskOrder.ID
    assert parse_task_order('updated_at_desc') is TaskOrder.UPDATED_AT_DESC


@pytest.mark.parametrize('value', ['updatedAt', 'ID', 'updated_at', '', 5, ['id']])
def test_parse_task_order_rejects_anything_else_naming_it_and_the_allowed_values(value):
    with pytest.raises(InvalidTaskOrder) as caught:
        parse_task_order(value)

    assert isinstance(caught.value, ValueError)
    assert repr(value) in str(caught.value)
    for member in TaskOrder:
        assert member.value in str(caught.value)
    assert caught.value.value == value
    assert caught.value.allowed == tuple(member.value for member in TaskOrder)


# id -> (updated_at, status); 2 and 5 share a timestamp.
_RECENCY_SEED = {
    1: ('2026-12-03T00:00:00.000Z', 'done'),
    2: ('2026-12-09T00:00:00.000Z', 'pending'),
    3: ('2026-12-01T00:00:00.000Z', 'done'),
    4: ('2026-12-11T00:00:00.000Z', 'done'),
    5: ('2026-12-09T00:00:00.000Z', 'done'),
    6: ('2026-12-05T00:00:00.000Z', 'pending'),
}
_RECENCY_ORDER = [4, 5, 2, 6, 1, 3]


def _seed_recency(root: str) -> None:
    for task_id, (updated_at, status) in _RECENCY_SEED.items():
        _put(root, task_id, status=status, updated_at=updated_at)
    _put(root, 7, status='done', updated_at='2026-12-31T00:00:00.000Z', tag='other')


def test_recency_order_is_updated_at_descending_with_ties_by_descending_id(root):
    _seed_recency(root)

    everything = _run(root, order=TaskOrder.UPDATED_AT_DESC)
    done = _run(root, order=TaskOrder.UPDATED_AT_DESC, statuses=['done'])

    assert [row['id'] for row in everything] == _RECENCY_ORDER
    assert [row['id'] for row in done] == [
        task_id for task_id in _RECENCY_ORDER if _RECENCY_SEED[task_id][1] == 'done'
    ]


@pytest.mark.parametrize(('limit', 'offset'), [(1, 0), (2, 1), (3, 3), (10, 0)])
def test_a_recency_window_is_the_slice_of_the_recency_ordered_population(root, limit, offset):
    _seed_recency(root)
    population = [
        row['id'] for row in _run(root, order=TaskOrder.UPDATED_AT_DESC, statuses=['done'])
    ]

    rows = _run(
        root, order=TaskOrder.UPDATED_AT_DESC, statuses=['done'],
        window=TaskWindow(limit=limit, offset=offset),
    )

    assert [row['id'] for row in rows] == population[offset:offset + limit]
    assert {row['total'] for row in rows} == {len(population)}


def test_a_recency_window_past_the_end_yields_one_total_row_with_null_id(root):
    _seed_recency(root)

    row = _only(_run(
        root, order=TaskOrder.UPDATED_AT_DESC, window=TaskWindow(limit=5, offset=6),
    ))

    assert row['id'] is None
    assert row['total'] == 6


# ── (j) the ids filter ────────────────────────────────────────────────


def test_ids_narrow_to_known_ids_in_order_not_argument_order(root):
    for task_id in range(1, 7):
        _put(root, task_id)
    _put(root, 3, tag='other')

    rows = _run(root, ids=[5, 2, 99])

    assert [row['id'] for row in rows] == [2, 5]
    assert {row['tag'] for row in _run(root, ids=[3])} == {'master'}


def test_ids_and_statuses_both_narrow(root):
    for task_id, status in [(1, 'done'), (2, 'pending'), (3, 'done'), (4, 'done')]:
        _put(root, task_id, status=status)

    rows = _run(root, ids=[1, 2, 3], statuses=['done'])

    assert [row['id'] for row in rows] == [1, 3]


def test_ids_compose_with_recency_order_and_the_window(root):
    _seed_recency(root)
    chosen = [1, 2, 4, 5, 6]
    population = [
        row['id'] for row in _run(root, ids=chosen, order=TaskOrder.UPDATED_AT_DESC)
    ]

    rows = _run(
        root, ids=chosen, order=TaskOrder.UPDATED_AT_DESC,
        window=TaskWindow(limit=2, offset=1),
    )

    assert population == [4, 5, 2, 6, 1]
    assert [row['id'] for row in rows] == population[1:3]
    assert {row['total'] for row in rows} == {len(chosen)}


def test_an_empty_ids_list_matches_nothing(root):
    for task_id in range(1, 4):
        _put(root, task_id)

    assert _run(root, ids=[]) == []
    row = _only(_run(root, ids=[], window=TaskWindow(limit=5, offset=0)))
    assert (row['id'], row['total']) == (None, 0)


def test_ids_are_bound_parameters_not_sql_text():
    query = task_rows_query(
        tag='master', statuses=None, projection=None, window=None, ids=[987654321],
    )

    assert '987654321' not in query.sql
