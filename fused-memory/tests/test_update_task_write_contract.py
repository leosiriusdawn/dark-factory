"""The update_task write contract at its public seams (task 9195).

``TaskInterceptor.update_task`` answers every refusal as a dict, through one
renderer, and resolves its incoming metadata once. These tests drive the
interceptor over a stub ``TaskBackendProtocol`` (an ``AsyncMock`` at the
injected backend seam) and, for the live-server rows, the real MCP tools over
the real interceptor and SQLite store.
"""

from __future__ import annotations

import logging
import sqlite3
from collections.abc import Callable
from typing import Any
from unittest.mock import AsyncMock

import pytest
import pytest_asyncio
from _submit_stack import Stack
from _submit_stack import passthrough_main_checkout as passthrough_main_checkout
from _submit_stack import stack as stack
from pydantic import ValidationError
from shared.mcp_envelope import error_envelope, write_failure_reason
from shared.task_metadata import TaskMetadata
from shared.task_metadata_wire import WriteModeError, write_modes
from shared.toolcall_markup import MARKUP_OVERRIDE_KEY
from shared.uuid_prefix import UUID_PREFIX_OVERRIDE_KEY

from fused_memory.backends.task_backend_errors import (
    AppendUnsupportedFieldError,
    DuplicateCandidateKeyError,
    LeakedEnvelopeMarkupError,
    MetadataNotAnObjectError,
    MetadataTooDeepError,
    NoFieldsToUpdateError,
    StatusWriteAuthorityError,
    TaskmasterError,
    TaskNotFoundError,
)
from fused_memory.middleware.task_interceptor import TaskInterceptor
from fused_memory.recon_state.event_buffer import EventBuffer

pytestmark = [pytest.mark.whole_tree_guard]


@pytest.fixture
def backend() -> AsyncMock:
    tm = AsyncMock()
    tm.get_task = AsyncMock(return_value={'id': '1', 'status': 'pending', 'title': 'T', 'metadata': {}})
    tm.update_task = AsyncMock(return_value={'success': True})
    tm.set_task_status = AsyncMock(return_value={'success': True})
    return tm


@pytest_asyncio.fixture
async def interceptor(backend, tmp_path):
    buffer = EventBuffer(db_path=tmp_path / 'events.db', buffer_size_threshold=100)
    await buffer.initialize()
    yield TaskInterceptor(backend, AsyncMock(), buffer)
    await buffer.close()


def _census_lines(caplog) -> list[str]:
    """Every WARNING the metadata census token marks, on any logger."""
    return [
        r.getMessage() for r in caplog.records
        if r.levelno >= logging.WARNING and 'task_metadata.schema_warning' in r.getMessage()
    ]


def _validation_error() -> ValidationError:
    try:
        TaskMetadata.model_validate({'operational_mode': 'bogus'})
    except ValidationError as exc:
        return exc
    raise AssertionError('the model accepted an invalid operational_mode')


def _write_mode_error() -> WriteModeError:
    try:
        write_modes(metadata_present=True, metadata_mode=None, text_present=False)
    except WriteModeError as exc:
        return exc
    raise AssertionError('write_modes accepted a mode-less metadata write')


# (factory, structured, the envelope's error_type; None for a structured refusal's own dict)
_BACKEND_REFUSALS = [
    pytest.param(
        lambda: DuplicateCandidateKeyError(7, 'pending', 'master', 'k'),
        False, 'DuplicateCandidateKeyError', id='duplicate_candidate_key',
    ),
    pytest.param(
        lambda: LeakedEnvelopeMarkupError('details', '</parameter>', {}, None),
        False, 'LeakedEnvelopeMarkupError', id='leaked_envelope_markup',
    ),
    pytest.param(_validation_error, False, 'ValidationError', id='pydantic_validation_error'),
    pytest.param(_write_mode_error, True, None, id='write_mode_error'),
    pytest.param(
        lambda: AppendUnsupportedFieldError(('title',), '1'),
        False, 'AppendUnsupportedFieldError', id='append_unsupported_field',
    ),
    pytest.param(
        lambda: NoFieldsToUpdateError('update_task', '1', ('title',)),
        False, 'NoFieldsToUpdateError', id='no_fields_to_update',
    ),
    pytest.param(lambda: MetadataTooDeepError('1'), False, 'MetadataTooDeepError', id='metadata_too_deep'),
    pytest.param(
        lambda: TaskmasterError('TASKMASTER_TOOL_ERROR', 'boom'), False, 'TaskmasterError', id='taskmaster_error',
    ),
    pytest.param(
        lambda: sqlite3.IntegrityError('UNIQUE constraint failed: tasks.tag, tasks.candidate_key'),
        False, 'IntegrityError', id='survivorless_integrity_error',
    ),
    pytest.param(
        lambda: StatusWriteAuthorityError('1', 'done'), True, None, id='status_write_authority',
    ),
]


@pytest.mark.asyncio
@pytest.mark.parametrize('make_exc,structured,error_type', _BACKEND_REFUSALS)
async def test_every_backend_refusal_is_returned_as_one_rendered_dict(
    interceptor, backend, tmp_path, make_exc: Callable[[], Exception], structured: bool, error_type: str | None,
):
    """Row 10: a raising backend write never escapes update_task as an exception."""
    exc = make_exc()
    backend.update_task.side_effect = exc

    result = await interceptor.update_task('1', str(tmp_path), description='new text')

    backend.update_task.assert_awaited_once()
    assert isinstance(result, dict)
    if structured:
        assert result == exc.to_error_dict()  # type: ignore[attr-defined]
    else:
        assert result == error_envelope(exc)
        assert result['error_type'] == error_type


@pytest.mark.asyncio
async def test_a_failing_under_lock_before_read_is_returned_as_a_dict(interceptor, backend, tmp_path):
    """Row 10: the recon-stage write's before-read raising is a refusal, not a raise."""
    missing = TaskNotFoundError('1')
    backend.get_task.side_effect = missing

    result = await interceptor.update_task(
        '1', str(tmp_path), agent_id='reconciliation-stage-2', description='new text',
    )

    assert result == error_envelope(missing)
    assert result['error_type'] == 'TaskNotFoundError'
    backend.update_task.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    'payload,received',
    [pytest.param('not json', 'invalid_json', id='invalid_json'), pytest.param('[1, 2]', 'array', id='array')],
)
async def test_unreadable_string_metadata_is_refused_once_before_the_backend(
    interceptor, backend, tmp_path, caplog, payload: str, received: str,
):
    """Row 9, in-process half: one parse, one census line, no backend call."""
    with caplog.at_level(logging.WARNING):
        result = await interceptor.update_task('1', str(tmp_path), metadata=payload, metadata_mode='merge')

    assert result == MetadataNotAnObjectError('1', received).to_error_dict()
    assert (result['success'], result['error'], result['received']) == (False, 'metadata_not_an_object', received)
    [line] = _census_lines(caplog)
    assert 'source=update_task' in line
    backend.update_task.assert_not_awaited()


@pytest.mark.asyncio
async def test_a_json_string_payload_reaches_the_backend_decoded(interceptor, backend, tmp_path):
    """Row 9: the backend receives the decoded object, not the text."""
    result = await interceptor.update_task('1', str(tmp_path), metadata='{"x_note": 1}', metadata_mode='merge')

    assert result == {'success': True}
    assert backend.update_task.await_args.kwargs['metadata'] == {'x_note': 1}


@pytest.mark.asyncio
async def test_the_tool_refuses_unreadable_metadata_with_one_census_line(stack: Stack, caplog):
    """Row 9, live-server half: one parse for the whole tool call, and the row is untouched."""
    task_id = await stack.seed('T', {'x_keep': 1})
    before = await stack.row(task_id)

    with caplog.at_level(logging.WARNING):
        reply = await stack.call('update_task', id=task_id, metadata='not json', metadata_mode='merge')

    assert reply == MetadataNotAnObjectError(task_id, 'invalid_json').to_error_dict()
    [line] = _census_lines(caplog)
    assert 'source=update_task' in line
    after = await stack.row(task_id)
    assert (after['metadata'], after['updatedAt']) == (before['metadata'], before['updatedAt'])


@pytest.mark.asyncio
async def test_a_dict_payload_through_the_tool_lands_with_its_override_flags_stripped(stack: Stack):
    """Row 9: the tool's override strips still run on the one resolved dict."""
    task_id = await stack.seed('T', {'x_keep': 1})

    reply = await stack.call(
        'update_task', id=task_id, metadata_mode='merge',
        metadata={'x_note': 1, MARKUP_OVERRIDE_KEY: True, UUID_PREFIX_OVERRIDE_KEY: True},
    )

    assert 'error' not in reply, reply
    stored = await stack.metadata(task_id)
    assert (stored['x_keep'], stored['x_note']) == (1, 1)
    assert MARKUP_OVERRIDE_KEY not in stored
    assert UUID_PREFIX_OVERRIDE_KEY not in stored


def _status_writes(failing: set[str]) -> Callable[..., Any]:
    """A backend status write that answers ``{'success': False}``, with no ``error`` key, for *failing* ids."""
    async def write(task_id: str, *_args: Any, **_kwargs: Any) -> dict[str, Any]:
        return {'success': False} if str(task_id) in failing else {'success': True}

    return write


@pytest.mark.asyncio
@pytest.mark.parametrize(
    'failing,batch_ok',
    [pytest.param({'2'}, False, id='one_write_failed_without_an_error_key'), pytest.param(set(), True, id='all_landed')],
)
async def test_a_csv_status_batch_succeeds_only_when_every_write_succeeds(
    interceptor, backend, tmp_path, failing: set[str], batch_ok: bool,
):
    """Row 11: the batch flag is write_failure_reason's verdict over every per-id reply."""
    backend.set_task_status.side_effect = _status_writes(failing)

    result = await interceptor.set_task_status('1,2,3', 'in-progress', str(tmp_path))

    assert [r['task_id'] for r in result['results']] == ['1', '2', '3']
    assert all(write_failure_reason(r['result']) is None for r in result['results']) is batch_ok
    assert result['success'] is batch_ok
