"""The WIRE shape of update_task's raw backend refusals, end to end (tasks 4039, 4867).

The module is named for the task-4039 append rejection; the task-4867
no-mutating-field refusal travels the same path and is pinned at the bottom.

The MCP tool refuses ``update_task(description=..., text_mode='append')``
earlier, at the wire, as a ``WriteModeError`` (``text_append_to_replace_only``)
through the shared rule ``shared/src/shared/task_metadata_wire.py::write_modes``.
This module pins the IN-PROCESS seam instead: a caller that reaches the
interceptor directly gets the backend floor's ``AppendUnsupportedFieldError``
as ``{'error': str(e), 'error_type': 'AppendUnsupportedFieldError'}`` naming
the offending field.

That shape is NOT produced by the backend guard alone: it is the product of
``TaskInterceptor.update_task``, which renders every exception raised through
the backend write with ``shared.mcp_envelope.error_envelope`` (task 9195), the
same keys ``@mcp_tool_errors()`` answers, so the in-process caller and the
wire see one reply. On this path the decorator only passes the returned dict
through; it converts nothing.

So this module drives a REAL ``SqliteTaskBackend`` behind a REAL
``TaskInterceptor``. The end-to-end checks compose the real ``mcp_tool_errors``
decorator over a handler that calls it exactly the way
``server/tools.py::update_task`` does (``return await
task_interceptor.update_task(...)``, no interposed ``except``), pinning the
wire shape rather than the decorator's conversion.

Separate file, deliberately: ``tests/test_sqlite_task_backend.py`` owns the
guard's own contract and every one of its cases stops at the backend function.
The subject here is the seam between three modules, not the backend.
"""

from __future__ import annotations

import uuid

import pytest
import pytest_asyncio

from fused_memory.backends.sqlite_task_backend import SqliteTaskBackend
from fused_memory.config.schema import TaskmasterConfig
from fused_memory.middleware.task_interceptor import TaskInterceptor
from fused_memory.middleware.ticket_store import TicketStore
from fused_memory.recon_state.event_buffer import EventBuffer
from fused_memory.server.tool_errors import mcp_tool_errors

_ORIGINAL_DESCRIPTION = (
    'ORIGINAL defect report. ' * 40
    + 'The multi-KB authored prose the four recorded live repros destroyed.'
)
_ADDENDUM = '\n\n--- PRD ADOPTION ---\nthis was meant to be appended'


@pytest_asyncio.fixture
async def stack(tmp_path):
    """A real ``(interceptor, backend, project_root)`` stack, curator OFF.

    ``config=None`` short-circuits ``TaskInterceptor._get_curator()`` so no
    ticket worker runs; this suite only ever drives ``update_task``.
    """
    cfg = TaskmasterConfig(project_root=str(tmp_path))
    backend = SqliteTaskBackend(cfg)
    await backend.start()

    unique = uuid.uuid4().hex[:8]
    event_buffer = EventBuffer(
        db_path=tmp_path / f'events_{unique}.db', buffer_size_threshold=100,
    )
    await event_buffer.initialize()
    store = TicketStore(tmp_path / f'tickets_{unique}.db')
    await store.initialize()

    interceptor = TaskInterceptor(
        backend, None, event_buffer, config=None, ticket_store=store,
    )
    await backend.add_task(
        project_root=str(tmp_path), title='t', description=_ORIGINAL_DESCRIPTION,
    )
    try:
        yield interceptor, backend, str(tmp_path)
    finally:
        await interceptor.close()
        await backend.close()
        await event_buffer.close()


@pytest.mark.asyncio
async def test_rejection_is_returned_by_the_interceptor_as_the_wire_reply(stack):
    """Hop 1: the in-process caller gets the dict ``mcp_tool_errors`` would answer.

    Before task 9195 the interceptor let this raise propagate raw and only the
    decorator rendered it; now the interceptor renders it itself, with the
    same ``error_type``, and the error still names the offending field.
    """
    interceptor, backend, project_root = stack

    result = await interceptor.update_task(
        '1', project_root, description=_ADDENDUM, text_mode='append',
    )

    assert result['error_type'] == 'AppendUnsupportedFieldError', result
    assert "'append' write to description:" in result['error'], result
    task = await backend.get_task('1', project_root=project_root)
    assert task['description'] == _ORIGINAL_DESCRIPTION, (
        f'original description must survive the rejected write; got: '
        f'{task["description"]!r}'
    )


@pytest.mark.asyncio
async def test_wire_reply_is_the_shape_agents_are_told_to_expect(stack):
    """Hop 2, end to end: the tool-shaped handler returns exactly the advertised reply.

    ``{'error': 'TASKMASTER_TOOL_ERROR: …description…',
       'error_type': 'AppendUnsupportedFieldError'}`` — the shape
    ``server/tools.py::update_task`` and the Stage-2 recon prompt both name.
    """
    interceptor, backend, project_root = stack

    @mcp_tool_errors('update_task')
    async def update_task_tool(**kwargs):
        # Mirrors the real tool body: the interceptor call is the tail of the
        # handler, wrapped in no try/except of its own.
        return await interceptor.update_task(**kwargs)

    result = await update_task_tool(
        task_id='1', project_root=project_root,
        title='Renamed', description=_ADDENDUM, text_mode='append',
    )

    assert result['error_type'] == 'AppendUnsupportedFieldError', (
        f'agents are told to branch on this error_type; got {result!r}'
    )
    assert result['error'].startswith('TASKMASTER_TOOL_ERROR: '), (
        f'the code must survive into the wire message; got {result["error"]!r}'
    )
    for name in ('title', 'description', 'text_mode'):
        assert name in result['error'], (
            f'the wire message must name {name!r}; got {result["error"]!r}'
        )
    task = await backend.get_task('1', project_root=project_root)
    assert task['description'] == _ORIGINAL_DESCRIPTION, (
        'a rejection reply must mean nothing was written'
    )


@pytest.mark.asyncio
async def test_fieldless_update_renders_as_error_type(stack):
    """Task 4867: the no-mutating-field refusal takes the SAME path.

    A fieldless ``update_task`` answers ``error_type='NoFieldsToUpdateError'``
    in process and through ``mcp_tool_errors`` alike, the false-success reply
    (``updated: True``) it replaces never appearing.
    """
    interceptor, backend, project_root = stack
    before = await backend.get_task('1', project_root=project_root)

    in_process = await interceptor.update_task('1', project_root, text_mode='replace')
    assert in_process['error_type'] == 'NoFieldsToUpdateError', in_process

    @mcp_tool_errors('update_task')
    async def update_task_tool(**kwargs):
        return await interceptor.update_task(**kwargs)

    result = await update_task_tool(task_id='1', project_root=project_root)

    assert result['error_type'] == 'NoFieldsToUpdateError', result
    assert result['error'].startswith('TASKMASTER_TOOL_ERROR: '), result
    assert 'updated' not in result, result
    assert await backend.get_task('1', project_root=project_root) == before
