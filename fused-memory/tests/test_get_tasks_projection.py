"""get_tasks(fields=...): the typed row projection of plans/dashboard-prd-lanes-prd.md §5.1.

Three faces of one projection: the pure ``task_projection`` module, the
in-process ``TaskInterceptor.get_tasks`` seam over a real SQLite store, and
the MCP tool.
"""

from __future__ import annotations

import contextlib
import json
import logging
import re
import sqlite3
import subprocess
from collections.abc import AsyncIterator, Awaitable, Callable
from dataclasses import dataclass
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock

import pytest
import pytest_asyncio
from shared.project_layout import tasks_db

from fused_memory.backends.sqlite_task_backend import SqliteTaskBackend
from fused_memory.backends.task_projection import (
    ALLOWED_FIELDS,
    TASK_ROW_KEYS,
    InvalidTaskProjectionField,
    TaskProjection,
    parse_task_projection,
)
from fused_memory.config.schema import TaskmasterConfig
from fused_memory.middleware.task_interceptor import TaskInterceptor
from fused_memory.reconciliation.event_buffer import EventBuffer
from fused_memory.server.tools import create_mcp_server

pytestmark = [pytest.mark.whole_tree_guard, pytest.mark.medium]

_FULL_ROW: dict[str, Any] = {
    'id': '7',
    'title': 'a task',
    'description': 'what it does',
    'details': 'how',
    'testStrategy': 'check it',
    'status': 'pending',
    'dependencies': [3],
    'priority': 'medium',
    'subtasks': [],
    'updatedAt': '2026-10-22T00:00:00Z',
    'metadata': {'prd_path': 'plans/x.md', 'other': 1},
    'claimant_run_id': None,
    'heartbeat_at': None,
    'candidate_key': None,
    'created_at': '2026-10-22T00:00:00.000Z',
    'created_at_source': 'stamped',
}


def _project(fields: object, row: dict[str, Any] = _FULL_ROW) -> dict[str, Any]:
    projection = parse_task_projection(fields)
    assert isinstance(projection, TaskProjection)
    return projection.apply(row)


# ── Pure projection contract ────────────────────────────────────────────


def test_the_literal_row_carries_exactly_the_allow_listed_keys():
    assert tuple(_FULL_ROW) == TASK_ROW_KEYS


def test_none_means_no_projection():
    assert parse_task_projection(None) is None


def test_requested_metadata_keys_present_on_the_task_are_kept_and_absent_ones_omitted():
    projected = _project(['id', 'metadata.prd_path', 'metadata.spawned_from'])

    assert projected == {'id': '7', 'metadata': {'prd_path': 'plans/x.md'}}


def test_id_is_always_returned():
    assert _project(['status']) == {'id': '7', 'status': 'pending'}
    assert _project([]) == {'id': '7'}


def test_a_requested_created_at_key_a_store_without_the_columns_lacks_is_omitted():
    unmigrated = {
        key: value
        for key, value in _FULL_ROW.items()
        if key not in ('created_at', 'created_at_source')
    }

    assert _project(['created_at', 'created_at_source'], unmigrated) == {'id': '7'}


def test_a_requested_core_row_key_the_row_lacks_fails_loudly_rather_than_vanishing():
    broken = {key: value for key, value in _FULL_ROW.items() if key != 'status'}

    with pytest.raises(KeyError, match='status'):
        _project(['status'], broken)


def test_no_metadata_entry_means_no_metadata_key():
    assert 'metadata' not in _project(['title'])


def test_a_coerced_empty_metadata_projects_an_empty_dict():
    row = {**_FULL_ROW, 'metadata': {}}

    assert _project(['metadata.prd_path'], row) == {'id': '7', 'metadata': {}}


def test_whole_metadata_subsumes_its_sub_keys():
    projected = _project(['metadata', 'metadata.prd_path'])

    assert projected == {'id': '7', 'metadata': _FULL_ROW['metadata']}


def test_duplicate_entries_collapse():
    duplicated = _project(['id', 'id', 'metadata.prd_path', 'metadata.prd_path'])

    assert duplicated == _project(['id', 'metadata.prd_path'])


def test_every_row_key_is_accepted_from_a_list_or_a_tuple():
    assert _project(list(TASK_ROW_KEYS)) == _FULL_ROW
    assert _project(tuple(TASK_ROW_KEYS)) == _FULL_ROW


@pytest.mark.parametrize(
    'entry',
    ['foo', '', 'metadata.', 'metadata.a-b', 'metadata.a.b', 'metadata.1a', 5],
)
def test_an_invalid_entry_is_named_verbatim_with_the_allowed_set(entry):
    with pytest.raises(InvalidTaskProjectionField) as caught:
        parse_task_projection(['id', entry])

    assert caught.value.field == entry
    assert caught.value.allowed == ALLOWED_FIELDS
    assert repr(entry) in str(caught.value)


@pytest.mark.parametrize('argument', ['id', {'id': 1}])
def test_a_non_list_argument_is_named_whole(argument):
    with pytest.raises(InvalidTaskProjectionField) as caught:
        parse_task_projection(argument)

    assert caught.value.field == argument
    assert caught.value.allowed == ALLOWED_FIELDS


# ── Real-store stack ────────────────────────────────────────────────────


def _git_init_root(path: Path) -> str:
    path.mkdir(parents=True)
    subprocess.run(['git', 'init', '-q', str(path)], check=True, capture_output=True)
    return str(path.resolve())


@dataclass(frozen=True)
class ProjectionStack:
    root: str
    backend: SqliteTaskBackend
    interceptor: TaskInterceptor
    server: Any
    seed: Callable[..., Awaitable[str]]

    async def call(self, **args: Any) -> Any:
        return await self.server._tool_manager.call_tool(
            'get_tasks', {'project_root': self.root, **args},
        )

    def corrupt(self, task_id: str, raw: str) -> None:
        with contextlib.closing(sqlite3.connect(tasks_db(self.root))) as conn, conn:
            conn.execute('UPDATE tasks SET metadata = ? WHERE id = ?', (raw, int(task_id)))

    def link(self, task_id: str, depends_on: str, tag: str = 'master') -> None:
        with contextlib.closing(sqlite3.connect(tasks_db(self.root))) as conn, conn:
            conn.execute(
                'INSERT INTO dependencies (tag, task_id, depends_on) VALUES (?, ?, ?)',
                (tag, int(task_id), int(depends_on)),
            )

    async def bulk_seed(self, n: int) -> list[tuple[str, str]]:
        """Seed ``n`` tasks cycling over ``_BULK_STATUS_CYCLE``; return their (id, status).

        Only the first goes through ``add_task``, which creates the store's own
        schema; the rest are INSERTed into that store file for volume.
        """
        statuses = [_BULK_STATUS_CYCLE[i % len(_BULK_STATUS_CYCLE)] for i in range(n)]
        first = int(await self.seed(statuses[0], _bulk_metadata(0)))
        rows = [
            (first + i, f'bulk task {i}', status, _json_or_none(_bulk_metadata(i)))
            for i, status in enumerate(statuses) if i > 0
        ]
        with contextlib.closing(sqlite3.connect(tasks_db(self.root))) as conn, conn:
            conn.executemany(
                "INSERT INTO tasks (tag, id, title, status, metadata, updated_at)"
                " VALUES ('master', ?, ?, ?, ?, '2026-10-22T00:00:00Z')",
                rows,
            )
        return [(str(first + i), status) for i, status in enumerate(statuses)]


_BULK_STATUS_CYCLE = ('done', 'pending', 'cancelled')


def _bulk_metadata(i: int) -> dict[str, Any] | None:
    return {'prd_path': f'plans/{i}.md'} if i % 2 == 0 else None


def _json_or_none(metadata: dict[str, Any] | None) -> str | None:
    return json.dumps(metadata) if metadata is not None else None


@pytest_asyncio.fixture
async def projection_stack(tmp_path: Path) -> AsyncIterator[ProjectionStack]:
    root = _git_init_root(tmp_path / 'project')
    backend = SqliteTaskBackend(TaskmasterConfig(project_root=root))
    await backend.start()
    interceptor = TaskInterceptor(backend, None, EventBuffer(db_path=None))
    server = create_mcp_server(AsyncMock(), task_interceptor=interceptor)
    seeded = 0

    async def seed(status: str = 'pending', metadata: dict[str, Any] | None = None) -> str:
        nonlocal seeded
        seeded += 1
        added = await backend.add_task(
            project_root=root,
            title=f'task {seeded}',
            description=f'seeded projection fixture task {seeded}',
            metadata=_json_or_none(metadata),
            status=status,
        )
        return str(added['id'])

    try:
        yield ProjectionStack(root, backend, interceptor, server, seed)
    finally:
        await interceptor.close()
        await backend.close()


# ── In-process face: TaskInterceptor.get_tasks ──────────────────────────


@pytest.mark.asyncio
async def test_the_allow_list_is_the_key_tuple_the_store_emits(projection_stack):
    await projection_stack.seed('pending', {'prd_path': 'p'})

    rows = (await projection_stack.backend.get_tasks(projection_stack.root))['tasks']

    assert tuple(rows[0]) == TASK_ROW_KEYS


@pytest.mark.asyncio
async def test_in_process_projection_keeps_only_requested_metadata_present(projection_stack):
    both = await projection_stack.seed('pending', {'prd_path': 'p', 'spawned_from': '12'})
    one = await projection_stack.seed('pending', {'prd_path': 'p'})
    none = await projection_stack.seed('pending', None)

    result = await projection_stack.interceptor.get_tasks(
        projection_stack.root,
        fields=['id', 'metadata.prd_path', 'metadata.spawned_from'],
    )

    assert result['tasks'] == [
        {'id': both, 'metadata': {'prd_path': 'p', 'spawned_from': '12'}},
        {'id': one, 'metadata': {'prd_path': 'p'}},
        {'id': none, 'metadata': {}},
    ]


@pytest.mark.asyncio
async def test_in_process_projection_composes_with_statuses(projection_stack):
    await projection_stack.seed('pending')
    done = await projection_stack.seed('done')

    result = await projection_stack.interceptor.get_tasks(
        projection_stack.root, statuses=['done'], fields=['status'],
    )

    assert result['tasks'] == [{'id': done, 'status': 'done'}]


@pytest.mark.asyncio
async def test_malformed_metadata_projects_as_empty_and_never_aborts(projection_stack):
    healthy = await projection_stack.seed('pending', {'prd_path': 'p'})
    unparseable = await projection_stack.seed('pending', {'prd_path': 'q'})
    not_an_object = await projection_stack.seed('pending', {'prd_path': 'r'})
    projection_stack.corrupt(unparseable, 'not json {')
    projection_stack.corrupt(not_an_object, '[1, 2]')

    result = await projection_stack.interceptor.get_tasks(
        projection_stack.root, fields=['metadata.prd_path'],
    )

    assert result['tasks'] == [
        {'id': healthy, 'metadata': {'prd_path': 'p'}},
        {'id': unparseable, 'metadata': {}},
        {'id': not_an_object, 'metadata': {}},
    ]


@pytest.mark.asyncio
async def test_the_backend_rejects_an_invalid_entry_in_process(projection_stack):
    await projection_stack.seed('pending')

    with pytest.raises(InvalidTaskProjectionField) as caught:
        await projection_stack.interceptor.get_tasks(projection_stack.root, fields=['foo'])

    assert caught.value.field == 'foo'


@pytest.mark.asyncio
async def test_a_tuple_projection_works_in_process(projection_stack):
    task_id = await projection_stack.seed('pending')

    result = await projection_stack.interceptor.get_tasks(projection_stack.root, fields=('id',))

    assert result['tasks'] == [{'id': task_id}]


@pytest.mark.asyncio
async def test_none_fields_returns_the_unprojected_rows(projection_stack):
    await projection_stack.seed('pending', {'prd_path': 'p'})
    await projection_stack.seed('done', None)

    explicit = await projection_stack.interceptor.get_tasks(projection_stack.root, fields=None)
    omitted = await projection_stack.interceptor.get_tasks(projection_stack.root)

    assert explicit == omitted


# ── The projection runs in SQL: exactness and the malformed-metadata gate ──

_EDGE_METADATA_TEXT = (
    '{"prd_path": "plans/e.md", "flag": true, "off": false, "nothing": null,'
    ' "nested": {"a": [1, {"b": "c"}], "d": {}}, "quoted": "say \\"hi\\" \\u00e9 ☃",'
    ' "real": 0.12345678901234568, "negzero": -0.0, "huge": 1e300,'
    ' "bigint": 12345678901234567890, "files": ["a.py"], "unrequested": 1}'
)

_EXACTNESS_PROJECTIONS: list[list[str]] = [
    ['id', 'metadata.prd_path', 'metadata.flag'],
    [
        'title', 'status', 'priority', 'dependencies', 'updatedAt',
        'metadata.files', 'metadata.prd_path', 'metadata.flag', 'metadata.off',
        'metadata.nothing', 'metadata.nested', 'metadata.quoted', 'metadata.real',
        'metadata.negzero', 'metadata.huge', 'metadata.bigint', 'metadata.absent',
    ],
    ['id', 'created_at', 'created_at_source'],
    ['metadata'],
    ['id', 'status'],
]


async def _seed_exactness_population(stack: ProjectionStack) -> None:
    edge = await stack.seed('pending', {'prd_path': 'x'})
    stack.corrupt(edge, _EDGE_METADATA_TEXT)
    await stack.seed('done', {'prd_path': 'plans/plain.md', 'other': 1})
    await stack.seed('pending', None)
    unparseable = await stack.seed('done', {'prd_path': 'y'})
    stack.corrupt(unparseable, 'not json {')
    not_an_object = await stack.seed('pending', {'prd_path': 'z'})
    stack.corrupt(not_an_object, '[1, 2]')
    duplicated = await stack.seed('blocked', {'prd_path': 'w'})
    stack.corrupt(duplicated, '{"prd_path": "first", "flag": 1, "prd_path": "last"}')


@pytest.mark.asyncio
@pytest.mark.parametrize('statuses', [None, ['pending', 'done']])
@pytest.mark.parametrize('fields', _EXACTNESS_PROJECTIONS)
async def test_a_projected_read_equals_the_projection_of_the_unprojected_rows(
    projection_stack, fields, statuses,
):
    await _seed_exactness_population(projection_stack)
    projection = parse_task_projection(fields)
    assert projection is not None

    unprojected = (await projection_stack.interceptor.get_tasks(
        projection_stack.root, statuses=statuses,
    ))['tasks']
    projected = (await projection_stack.interceptor.get_tasks(
        projection_stack.root, statuses=statuses, fields=fields,
    ))['tasks']

    assert json.dumps(projected) == json.dumps([projection.apply(row) for row in unprojected])


@pytest.mark.asyncio
async def test_unprojected_rows_still_carry_the_created_at_pair(projection_stack):
    await _seed_exactness_population(projection_stack)

    rows = (await projection_stack.interceptor.get_tasks(projection_stack.root))['tasks']

    assert rows
    assert all(tuple(row) == TASK_ROW_KEYS for row in rows)


_BACKEND_LOGGER = 'fused_memory.backends.sqlite_task_backend'


def _malformed_metadata_warnings(caplog: pytest.LogCaptureFixture) -> list[str]:
    return [
        record.getMessage() for record in caplog.records
        if record.name == _BACKEND_LOGGER
        and record.levelno == logging.WARNING
        and 'malformed metadata JSON' in record.getMessage()
    ]


@pytest.mark.asyncio
@pytest.mark.parametrize('raw', ['not json {', '[1, 2]'])
async def test_a_projection_naming_no_metadata_never_reads_a_malformed_row(
    projection_stack, caplog, raw,
):
    task_id = await projection_stack.seed('pending', {'prd_path': 'p'})
    projection_stack.corrupt(task_id, raw)

    with caplog.at_level(logging.WARNING, logger=_BACKEND_LOGGER):
        result = await projection_stack.interceptor.get_tasks(
            projection_stack.root, fields=['id', 'status'],
        )

    assert result['tasks'] == [{'id': task_id, 'status': 'pending'}]
    assert _malformed_metadata_warnings(caplog) == []


@pytest.mark.asyncio
async def test_a_projection_naming_a_metadata_key_still_warns_on_a_malformed_row(
    projection_stack, caplog,
):
    task_id = await projection_stack.seed('pending', {'prd_path': 'p'})
    projection_stack.corrupt(task_id, 'not json {')

    with caplog.at_level(logging.WARNING, logger=_BACKEND_LOGGER):
        result = await projection_stack.interceptor.get_tasks(
            projection_stack.root, fields=['metadata.prd_path'],
        )

    assert result['tasks'] == [{'id': task_id, 'metadata': {}}]
    warnings = _malformed_metadata_warnings(caplog)
    assert len(warnings) == 1
    assert f'id={task_id} ' in warnings[0]


# ── The windowed page seam: get_task_page ───────────────────────────────


def _page_readers(stack: ProjectionStack) -> tuple[Any, Any]:
    return stack.backend, stack.interceptor


@pytest.mark.asyncio
@pytest.mark.parametrize(('limit', 'offset'), [(1, 0), (7, 3), (40, 25), (100, 0)])
@pytest.mark.parametrize('fields', [None, ['id', 'status', 'metadata.prd_path']])
async def test_a_page_is_the_window_of_the_unpaged_read(projection_stack, fields, limit, offset):
    await projection_stack.bulk_seed(60)
    statuses = ['done', 'pending']
    unpaged = (await projection_stack.interceptor.get_tasks(
        projection_stack.root, statuses=statuses, fields=fields,
    ))['tasks']

    for reader in _page_readers(projection_stack):
        page = await reader.get_task_page(
            projection_stack.root, statuses=statuses, fields=fields,
            limit=limit, offset=offset,
        )
        assert page == {'tasks': unpaged[offset:offset + limit], 'total': len(unpaged)}


@pytest.mark.asyncio
async def test_a_page_past_the_end_is_empty_and_still_reports_the_total(projection_stack):
    seeded = await projection_stack.bulk_seed(9)
    done = [task_id for task_id, status in seeded if status == 'done']

    for reader in _page_readers(projection_stack):
        page = await reader.get_task_page(
            projection_stack.root, statuses=['done'], limit=5, offset=50,
        )
        assert page == {'tasks': [], 'total': len(done)}


@pytest.mark.asyncio
async def test_an_empty_statuses_list_pages_nothing(projection_stack):
    await projection_stack.bulk_seed(3)

    for reader in _page_readers(projection_stack):
        page = await reader.get_task_page(
            projection_stack.root, statuses=[], limit=5, offset=0,
        )
        assert page == {'tasks': [], 'total': 0}


@pytest.mark.asyncio
@pytest.mark.parametrize('fields', [None, ['metadata.prd_path']])
async def test_only_malformed_metadata_inside_the_window_is_decoded(
    projection_stack, caplog, fields,
):
    inside = await projection_stack.seed('pending', {'prd_path': 'a'})
    await projection_stack.seed('pending', {'prd_path': 'b'})
    outside = await projection_stack.seed('pending', {'prd_path': 'c'})
    projection_stack.corrupt(inside, 'not json {')
    projection_stack.corrupt(outside, '[1, 2]')

    with caplog.at_level(logging.WARNING, logger=_BACKEND_LOGGER):
        page = await projection_stack.interceptor.get_task_page(
            projection_stack.root, fields=fields, limit=2, offset=0,
        )

    assert page['total'] == 3
    assert page['tasks'][0]['id'] == inside
    assert page['tasks'][0]['metadata'] == {}
    warnings = _malformed_metadata_warnings(caplog)
    assert len(warnings) == 1
    assert f'id={inside} ' in warnings[0]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ('limit', 'offset', 'named'),
    [(0, 0, '0'), (-3, 0, '-3'), (5, -1, '-1'), (True, 0, 'True'), (5, '2', "'2'")],
)
async def test_an_invalid_window_reaching_the_backend_raises_naming_the_value(
    projection_stack, limit, offset, named,
):
    await projection_stack.seed('pending')

    with pytest.raises(ValueError, match=re.escape(named)):
        await projection_stack.backend.get_task_page(
            projection_stack.root, limit=limit, offset=offset,
        )


# ── Dependencies: read only for the tasks returned, and only when projected ──


def _dependencies_of(tasks: list[dict[str, Any]]) -> list[tuple[str, list[int]]]:
    return [(task['id'], task['dependencies']) for task in tasks]


@pytest.mark.asyncio
async def test_every_read_shape_carries_each_returned_task_s_own_dependencies(projection_stack):
    seeded = await projection_stack.bulk_seed(12)
    ids = [task_id for task_id, _ in seeded]
    edges = [
        (ids[i], ids[j]) for i in range(len(ids)) for j in range(i) if (7 * i + j) % 3 == 0
    ]
    for task_id, depends_on in edges:
        projection_stack.link(task_id, depends_on)
    projection_stack.link(ids[0], ids[1], tag='other')
    expected = [
        (task_id, sorted(int(dep) for task, dep in edges if task == task_id)) for task_id in ids
    ]
    statuses = ['done', 'pending']
    status_of = dict(seeded)
    interceptor, root = projection_stack.interceptor, projection_stack.root

    whole = (await interceptor.get_tasks(root))['tasks']
    filtered = (await interceptor.get_tasks(
        root, statuses=statuses, fields=['dependencies'],
    ))['tasks']

    assert _dependencies_of(whole) == expected
    assert _dependencies_of(filtered) == [
        (task_id, deps) for task_id, deps in expected if status_of[task_id] in statuses
    ]
    for limit, offset in ((1, 0), (4, 3), (5, 9)):
        page = await interceptor.get_task_page(
            root, fields=['dependencies'], limit=limit, offset=offset,
        )
        assert _dependencies_of(page['tasks']) == expected[offset:offset + limit]


@pytest.mark.asyncio
async def test_a_read_whose_projection_drops_dependencies_never_reads_them(projection_stack):
    """With the dependencies table renamed away, only a read that projects them can fail."""
    await projection_stack.bulk_seed(4)
    with contextlib.closing(sqlite3.connect(tasks_db(projection_stack.root))) as conn, conn:
        conn.execute('ALTER TABLE dependencies RENAME TO dependencies_hidden')
    interceptor, root = projection_stack.interceptor, projection_stack.root

    unpaged = await interceptor.get_tasks(root, statuses=['done'], fields=['id', 'status'])
    paged = await interceptor.get_task_page(
        root, fields=['metadata.prd_path'], limit=2, offset=1,
    )

    assert [task['status'] for task in unpaged['tasks']] == ['done', 'done']
    assert (len(paged['tasks']), paged['total']) == (2, 4)
    with pytest.raises(sqlite3.OperationalError, match='no such table: dependencies'):
        await interceptor.get_tasks(root, fields=['dependencies'])


# ── MCP tool face: boundary rows 1–3 (plans/dashboard-prd-lanes-prd.md §6) ──

_REQUESTED = ['id', 'metadata.prd_path', 'metadata.spawned_from']


@pytest.mark.asyncio
async def test_row1_the_tool_projects_each_row_to_id_and_requested_metadata(projection_stack):
    seeded = {
        await projection_stack.seed('pending', {'prd_path': 'plans/a.md', 'other': 1}): {
            'prd_path': 'plans/a.md',
        },
        await projection_stack.seed('done', {
            'prd_path': 'plans/b.md', 'spawned_from': '41', 'unrelated': [1, 2],
        }): {'prd_path': 'plans/b.md', 'spawned_from': '41'},
        await projection_stack.seed('pending', {'unrelated': 'x'}): {},
        await projection_stack.seed('blocked', None): {},
    }

    result = await projection_stack.call(fields=_REQUESTED)

    assert {row['id']: row['metadata'] for row in result['tasks']} == seeded
    assert all(set(row) == {'id', 'metadata'} for row in result['tasks'])
    assert result['project_root'] == projection_stack.root
    assert 'project_id' in result
    assert 'pagination' not in result


@pytest.mark.asyncio
async def test_row1_none_fields_is_byte_identical_to_omitting_it(projection_stack):
    await projection_stack.seed('pending', {'prd_path': 'plans/a.md'})
    await projection_stack.seed('done', None)

    explicit = await projection_stack.call(fields=None)
    omitted = await projection_stack.call()
    unprojected = await projection_stack.backend.get_tasks(projection_stack.root)

    assert json.dumps(explicit, sort_keys=False) == json.dumps(omitted, sort_keys=False)
    assert explicit['tasks'] == unprojected['tasks']
    assert all(tuple(row) == TASK_ROW_KEYS for row in explicit['tasks'])


@pytest.mark.asyncio
@pytest.mark.parametrize('entry', ['foo', 'metadata.a-b'])
async def test_row2_an_invalid_entry_is_a_validation_error_naming_it(projection_stack, entry):
    await projection_stack.seed('pending')

    result = await projection_stack.call(fields=[entry])

    assert set(result) == {'error', 'error_type', 'field', 'allowed'}
    assert result['error_type'] == 'ValidationError'
    assert result['field'] == entry
    assert result['allowed'] == list(ALLOWED_FIELDS)
    assert entry in result['error']


@pytest.mark.asyncio
async def test_row2_a_bare_string_is_a_validation_error_not_a_pydantic_one(projection_stack):
    await projection_stack.seed('pending')

    result = await projection_stack.call(fields='id')

    assert result['error_type'] == 'ValidationError'
    assert result['field'] == 'id'
    assert result['allowed'] == list(ALLOWED_FIELDS)


async def _walk_pages(
    stack: ProjectionStack, **args: Any,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    rows: list[dict[str, Any]] = []
    envelopes: list[dict[str, Any]] = []
    offset = 0
    while True:
        page = await stack.call(statuses=['done', 'pending'], page_size=2000, offset=offset, **args)
        rows.extend(page['tasks'])
        envelopes.append(page['pagination'])
        if not page['pagination']['has_more']:
            return rows, envelopes
        offset += page['pagination']['page_size']


@pytest.mark.asyncio
async def test_row3_projected_pages_tile_the_filtered_population(projection_stack):
    seeded = await projection_stack.bulk_seed(4500)
    expected_ids = [task_id for task_id, status in seeded if status in ('done', 'pending')]

    rows, envelopes = await _walk_pages(
        projection_stack, fields=['id', 'status', 'metadata.prd_path'],
    )
    _, unprojected_envelopes = await _walk_pages(projection_stack)

    assert len(expected_ids) == 3000
    assert [row['id'] for row in rows] == expected_ids
    assert len(envelopes) == 2
    assert all(
        set(envelope) == {'total', 'offset', 'page_size', 'returned', 'has_more'}
        for envelope in envelopes
    )
    assert envelopes == unprojected_envelopes
    assert all(set(row) <= {'id', 'status', 'metadata'} for row in rows)
    assert all(row['status'] in ('done', 'pending') for row in rows)
