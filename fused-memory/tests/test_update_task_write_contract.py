"""The update_task write contract at its public seams (task 9195).

``TaskInterceptor.update_task`` answers every refusal as a dict, through one
renderer, and resolves its incoming metadata once. These tests drive the
interceptor over a stub ``TaskBackendProtocol`` (an ``AsyncMock`` at the
injected backend seam) and, for the live-server rows, the real MCP tools over
the real interceptor and SQLite store.
"""

from __future__ import annotations

import json
import logging
import os
import sqlite3
from collections.abc import AsyncIterator, Awaitable, Callable
from dataclasses import dataclass
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock

import pytest
import pytest_asyncio
from _out_of_band_task_writes import write_task_out_of_band
from _submit_stack import Stack, built_stack
from _submit_stack import passthrough_main_checkout as passthrough_main_checkout
from _submit_stack import stack as stack
from pydantic import ValidationError
from shared.mcp_envelope import error_envelope, write_failure_reason
from shared.task_metadata import TaskMetadata
from shared.task_metadata_wire import WriteModeError, write_modes
from shared.toolcall_markup import MARKUP_OVERRIDE_KEY
from shared.uuid_prefix import UUID_PREFIX_OVERRIDE_KEY

from fused_memory.backends.sqlite_task_backend import SqliteTaskBackend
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
from fused_memory.config.schema import TaskmasterConfig
from fused_memory.middleware.deterministic_task_guard import (
    deterministic_task_error,
    deterministic_task_violations,
)
from fused_memory.middleware.task_interceptor import TaskInterceptor, interceptor_write_succeeded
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
        lambda: LeakedEnvelopeMarkupError('details', '\x3c/parameter>', {}, None),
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
        assert isinstance(exc, (WriteModeError, StatusWriteAuthorityError))
        assert result == exc.to_error_dict()
    else:
        assert result == error_envelope(exc)
        assert result['error_type'] == error_type
    assert interceptor_write_succeeded(result) is False


@pytest.mark.asyncio
@pytest.mark.defect('review:9195:dc8d145063d2')
@pytest.mark.parametrize('exc', [TimeoutError(), AssertionError()], ids=lambda e: type(e).__name__)
async def test_an_empty_message_refusal_is_never_read_as_success(
    interceptor, backend, tmp_path, exc: Exception,
):
    """A backend raise whose message is empty still renders as a refusal the success predicate reads."""
    backend.update_task.side_effect = exc

    result = await interceptor.update_task('1', str(tmp_path), description='new text')

    assert interceptor_write_succeeded(result) is False
    assert result['error']
    assert result['error_type'] == type(exc).__name__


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



# Row 12: update_task runs the deterministic guard on the metadata the write leaves behind.


@dataclass
class _Seam:
    """One way to reach update_task, with the store behind it."""

    root: str
    seed: Callable[[dict[str, Any]], Awaitable[str]]
    update: Callable[..., Awaitable[dict[str, Any]]]
    row: Callable[[str], Awaitable[dict[str, Any]]]


@pytest_asyncio.fixture(params=['tool_over_enforcing_store', 'interceptor_over_warn_mode_store'])
async def seam(request, tmp_path: Path) -> AsyncIterator[_Seam]:
    if request.param == 'tool_over_enforcing_store':
        async with built_stack(tmp_path) as built:
            yield _Seam(
                root=built.root,
                seed=lambda metadata: built.seed('T', metadata),
                update=lambda task_id, **args: built.call('update_task', id=task_id, **args),
                row=built.row,
            )
        return
    root = tmp_path / 'warn'
    root.mkdir()
    backend = SqliteTaskBackend(TaskmasterConfig(project_root=str(root)), task_metadata_enforce=False)
    await backend.start()
    buffer = EventBuffer(db_path=tmp_path / 'warn-events.db', buffer_size_threshold=100)
    await buffer.initialize()
    interceptor = TaskInterceptor(backend, None, buffer)

    async def seed(metadata: dict[str, Any]) -> str:
        return str((await backend.add_task(project_root=str(root), title='T', metadata=json.dumps(metadata)))['id'])

    try:
        yield _Seam(
            root=str(root),
            seed=seed,
            update=lambda task_id, **args: interceptor.update_task(task_id, str(root), **args),
            row=lambda task_id: backend.get_task(task_id, project_root=str(root)),
        )
    finally:
        await interceptor.close()
        await buffer.close()
        await backend.close()


def _install_script(root: str, relpath: str = 'scripts/check.sh') -> Path:
    script = Path(root) / relpath
    script.parent.mkdir(parents=True, exist_ok=True)
    script.write_text('#!/bin/sh\nexit 0\n')
    os.chmod(script, 0o755)
    return script


_PREDICATE = {'script': 'scripts/check.sh', 'timeout_secs': 60, 'kind': 'predicate'}
_DATED = {'mode': 'dated', 'at': '2026-12-01T00:00:00+00:00'}


async def _refused_unchanged(seam: _Seam, task_id: str, expected: dict[str, Any] | None, **args: Any) -> None:
    before = await seam.row(task_id)
    result = await seam.update(task_id, **args)
    assert expected is not None
    assert result == expected
    assert await seam.row(task_id) == before


@pytest.mark.asyncio
async def test_a_kind_flip_to_a_deterministic_no_op_is_refused_by_the_guard(seam: _Seam):
    """(a) the ill-formed no-op invariant, judged before the write."""
    task_id = await seam.seed({'x_keep': 1})
    expected = deterministic_task_error('deterministic', {'x_keep': 1, 'task_kind': 'deterministic'}, seam.root)
    assert expected is not None and expected['error_type'] == 'ValidationError'
    assert 'no-op' in expected['error']
    await _refused_unchanged(seam, task_id, expected, metadata={'task_kind': 'deterministic'}, metadata_mode='merge')


@pytest.mark.asyncio
async def test_a_malformed_milestone_delta_is_refused_by_the_milestone_invariant(seam: _Seam):
    """(b) the milestone invariant holds on a normal task's update."""
    task_id = await seam.seed({'x_keep': 1})
    bad = {'mode': 'bogus'}
    expected = deterministic_task_error('normal', {'x_keep': 1, 'milestone': bad}, seam.root)
    assert expected is not None and 'milestone' in expected['error']
    await _refused_unchanged(seam, task_id, expected, metadata={'milestone': bad}, metadata_mode='merge')


@pytest.mark.asyncio
async def test_a_milestone_re_arm_lands_after_its_script_is_gone_but_a_before_done_delta_does_not(seam: _Seam):
    """(c) the script is stat'ed only for a task_kind or before_done delta."""
    script = _install_script(seam.root)
    task_id = await seam.seed({'task_kind': 'deterministic', 'before_done': _PREDICATE, 'milestone': _DATED})
    script.unlink()

    later = {'mode': 'dated', 'at': '2027-01-01T00:00:00+00:00'}
    landed = await seam.update(task_id, metadata={'milestone': later}, metadata_mode='merge')
    assert write_failure_reason(landed) is None, landed
    assert (await seam.row(task_id))['metadata']['milestone'] == later

    retimed = {**_PREDICATE, 'timeout_secs': 120}
    before = await seam.row(task_id)
    refused = await seam.update(task_id, metadata={'before_done': retimed}, metadata_mode='merge')
    assert refused['error_type'] == 'ValidationError'
    assert 'scripts/check.sh' in refused['error'] and 'does not exist' in refused['error']
    assert await seam.row(task_id) == before


@pytest.mark.asyncio
async def test_an_additive_delta_is_judged_merged_with_the_stored_metadata(seam: _Seam):
    """(d) additive: the stored always_escalates meets the delta's predicate."""
    _install_script(seam.root)
    stored = {'task_kind': 'deterministic', 'always_escalates': True}
    task_id = await seam.seed(stored)
    expected = deterministic_task_error('deterministic', {**stored, 'before_done': _PREDICATE}, seam.root)
    assert expected is not None and 'always_escalates' in expected['error']
    await _refused_unchanged(seam, task_id, expected, metadata={'before_done': _PREDICATE}, metadata_mode='additive')


@pytest.mark.asyncio
async def test_a_replace_that_drops_before_done_from_a_deterministic_task_is_refused(seam: _Seam):
    """(d) replace: the payload is the whole result, so dropping before_done is a no-op task."""
    _install_script(seam.root)
    task_id = await seam.seed({'task_kind': 'deterministic', 'before_done': _PREDICATE, 'milestone': _DATED})
    payload = {'task_kind': 'deterministic', 'milestone': _DATED}
    expected = deterministic_task_error('deterministic', payload, seam.root)
    assert expected is not None and 'no-op' in expected['error']
    await _refused_unchanged(seam, task_id, expected, metadata=payload, metadata_mode='replace')


@pytest.mark.asyncio
async def test_a_delta_the_guard_does_not_read_lands_on_ill_formed_stored_metadata(seam: _Seam):
    """(e) a recurrence on a deploy carrier with a missing script is the guard's to refuse, not this write's."""
    stored = {
        'task_kind': 'deterministic',
        'before_done': {'script': 'scripts/gone.sh', 'timeout_secs': 60},
        'recurrence': {'key': 'daily', 'interval_secs': 86400},
    }
    task_id = await seam.seed(stored)
    assert deterministic_task_error('deterministic', stored, seam.root) is not None

    landed = await seam.update(task_id, metadata={'x_note': 1}, metadata_mode='merge')

    assert write_failure_reason(landed) is None, landed
    assert (await seam.row(task_id))['metadata']['x_note'] == 1


@pytest.mark.asyncio
@pytest.mark.defect('review:9195:b536874e0204')
async def test_an_x_finding_run_delta_on_a_trigger_chain_carrier_is_refused(seam: _Seam):
    """(f) every key the guard reads triggers it: a chain task must not carry x_finding_run."""
    stored = {
        'task_kind': 'deterministic',
        'always_escalates': True,
        'trigger_chain': {'role': 'human_gate', 'skill': 'review', 'run_id': 'review-p-1'},
    }
    task_id = await seam.seed(stored)
    assert deterministic_task_error('deterministic', stored, seam.root) is None
    expected = deterministic_task_error('deterministic', {**stored, 'x_finding_run': 'run-1'}, seam.root)
    assert expected is not None and 'x_finding_run' in expected['error']
    await _refused_unchanged(seam, task_id, expected, metadata={'x_finding_run': 'run-1'}, metadata_mode='merge')


@pytest.mark.asyncio
async def test_a_refusal_the_stored_row_already_draws_does_not_lock_it(seam: _Seam):
    """(g) a legacy unknown before_done key: a milestone re-arm lands, a delta that changes the verdict does not."""
    _install_script(seam.root)
    stored = {'task_kind': 'deterministic', 'before_done': {**_PREDICATE, 'legacy_flag': 1}, 'milestone': _DATED}
    task_id = await seam.seed(stored)
    legacy = deterministic_task_error('deterministic', stored, seam.root)
    assert legacy is not None and legacy['error_type'] == 'UnsupportedTaskMetadata'

    later = {'mode': 'dated', 'at': '2027-01-01T00:00:00+00:00'}
    landed = await seam.update(task_id, metadata={'milestone': later}, metadata_mode='merge')
    assert write_failure_reason(landed) is None, landed
    assert (await seam.row(task_id))['metadata']['milestone'] == later

    bad = {'mode': 'bogus'}
    expected = deterministic_task_error('deterministic', {**stored, 'milestone': bad}, seam.root)
    assert expected is not None and expected != legacy
    await _refused_unchanged(seam, task_id, expected, metadata={'milestone': bad}, metadata_mode='merge')


def _introduced(stored: dict[str, Any], delta: dict[str, Any], root: str) -> dict[str, Any]:
    """The guard's error for the first violation of the merged result that reads a key of *delta*."""
    for violation in deterministic_task_violations(
        {**stored, **delta}.get('task_kind', 'normal'), {**stored, **delta}, root,
    ):
        if not violation.reads.isdisjoint(delta):
            return violation.error
    raise AssertionError('the delta introduces no violation')


# (i) A legacy JSON-bool milestone (esc-4528-2) breaks the first clause the guard checks, so a
# violation the delta introduces behind it is invisible to the guard's first-refusal answer.
_LEGACY_MILESTONE = True


async def _seed_legacy(seam: _Seam, stored: dict[str, Any], *, strip: tuple[str, ...] = ('milestone',)) -> str:
    """A row holding *stored* as written before today's rules: seeded without *strip*, then set out of band."""
    task_id = await seam.seed({key: value for key, value in stored.items() if key not in strip})
    write_task_out_of_band(seam.root, task_id, metadata=json.dumps(stored))
    assert (await seam.row(task_id))['metadata'] == stored
    return task_id


@pytest.mark.asyncio
async def test_a_recurrence_on_a_normal_task_is_refused_behind_a_legacy_milestone(seam: _Seam):
    """(i) recurrence attached to a normal task whose stored milestone is a legacy bool."""
    stored = {'milestone': _LEGACY_MILESTONE, 'x_keep': 1}
    task_id = await _seed_legacy(seam, stored)
    delta = {'recurrence': {'key': 'daily', 'interval_secs': 86400}}
    expected = _introduced(stored, delta, seam.root)
    assert "requires task_kind='deterministic'" in expected['error']
    await _refused_unchanged(seam, task_id, expected, metadata=delta, metadata_mode='merge')


@pytest.mark.asyncio
async def test_a_before_done_naming_a_missing_script_is_refused_behind_a_legacy_milestone(seam: _Seam):
    """(i) the script stat still runs when an earlier clause is already broken."""
    stored = {'milestone': _LEGACY_MILESTONE, 'x_keep': 1}
    task_id = await _seed_legacy(seam, stored)
    delta = {
        'task_kind': 'deterministic',
        'before_done': {'script': 'scripts/missing.sh', 'timeout_secs': 60, 'kind': 'predicate'},
    }
    expected = _introduced(stored, delta, seam.root)
    assert 'scripts/missing.sh' in expected['error'] and 'does not exist' in expected['error']
    await _refused_unchanged(seam, task_id, expected, metadata=delta, metadata_mode='merge')


@pytest.mark.asyncio
@pytest.mark.defect('review:9195:b536874e0204')
async def test_an_x_finding_run_delta_on_a_carrier_is_refused_behind_a_legacy_milestone(seam: _Seam):
    """(i) case (f) on a human_gate carrier whose stored milestone is a legacy bool."""
    stored = {
        'task_kind': 'deterministic',
        'always_escalates': True,
        'milestone': _LEGACY_MILESTONE,
        'trigger_chain': {'role': 'human_gate', 'skill': 'review', 'run_id': 'review-p-1'},
    }
    task_id = await _seed_legacy(seam, stored)
    delta = {'x_finding_run': 'run-1'}
    expected = _introduced(stored, delta, seam.root)
    assert 'x_finding_run' in expected['error']
    await _refused_unchanged(seam, task_id, expected, metadata=delta, metadata_mode='merge')


@pytest.mark.asyncio
async def test_a_delta_leaving_the_legacy_milestone_alone_still_lands(seam: _Seam):
    """(i) a well-formed delta on a row whose only violation reads keys it does not touch."""
    stored = {'milestone': _LEGACY_MILESTONE, 'x_keep': 1}
    task_id = await _seed_legacy(seam, stored)
    landed = await seam.update(task_id, metadata={'always_escalates': False}, metadata_mode='merge')
    assert write_failure_reason(landed) is None, landed
    assert (await seam.row(task_id))['metadata']['always_escalates'] is False


@pytest.mark.asyncio
async def test_a_milestone_delta_breaking_recheck_secs_is_refused_behind_a_legacy_before_done_key(seam: _Seam):
    """(j) the recheck clause's milestone half is judged even when before_done carries a legacy key."""
    _install_script(seam.root)
    stored = {
        'task_kind': 'deterministic',
        'before_done': {**_PREDICATE, 'recheck_secs': 86400, 'legacy_flag': 1},
        'milestone': _DATED,
    }
    task_id = await seam.seed(stored)
    legacy = deterministic_task_error('deterministic', stored, seam.root)
    assert legacy is not None and legacy['error_type'] == 'UnsupportedTaskMetadata'

    delta = {'milestone': {'mode': 'delayed', 'after_secs': 60}}
    expected = deterministic_task_error(
        'deterministic', {**stored, 'before_done': {**_PREDICATE, 'recheck_secs': 86400}, **delta}, seam.root,
    )
    assert expected is not None and "mode='dated'" in expected['error']
    await _refused_unchanged(seam, task_id, expected, metadata=delta, metadata_mode='merge')


@pytest.mark.asyncio
async def test_a_recurrence_on_a_row_with_an_invalid_stored_task_kind_is_refused(seam: _Seam):
    """(j) an invalid stored task_kind does not hide the recurrence carrier clause."""
    stored = {'task_kind': 'decide-first', 'x_keep': 1}
    task_id = await _seed_legacy(seam, stored, strip=('task_kind',))
    delta = {'recurrence': {'key': 'daily', 'interval_secs': 86400}}
    expected = _introduced(stored, delta, seam.root)
    assert "requires task_kind='deterministic'" in expected['error']
    assert "'decide-first'" in expected['error']
    await _refused_unchanged(seam, task_id, expected, metadata=delta, metadata_mode='merge')


@pytest.mark.asyncio
@pytest.mark.parametrize('mode', ['merge', 'additive'])
async def test_a_stored_non_object_blob_is_judged_as_holding_nothing(interceptor, backend, tmp_path, mode):
    """(h) a stored blob that is JSON but not an object keeps nothing, so the delta alone is the result judged."""
    backend.get_task.return_value = {'id': '1', 'status': 'pending', 'title': 'T', 'metadata': '[1]'}
    delta = {'task_kind': 'deterministic'}
    expected = deterministic_task_error('deterministic', delta, str(tmp_path))
    assert expected is not None and 'no-op' in expected['error']

    result = await interceptor.update_task('1', str(tmp_path), metadata=delta, metadata_mode=mode)

    assert result == expected
    backend.update_task.assert_not_awaited()


# Planning-mode submit: one resolution of the metadata, through the shared census.


@pytest.mark.asyncio
async def test_planning_mode_refuses_unreadable_metadata_through_the_census(stack: Stack, caplog):
    """The planning path's refusal is the shared reader's, so it is censused (no hand-rolled json.loads)."""
    with caplog.at_level(logging.WARNING):
        result = await stack.interceptor.submit_task(
            stack.root, title='Planned', description='d', planning_mode=True, metadata='not json',
        )

    assert set(result) == {'error', 'error_type'}, result
    assert result['error_type'] == 'ValidationError'
    assert await stack.task_count() == 0
    planning_lines = [line for line in _census_lines(caplog) if 'source=submit_task[planning_mode]' in line]
    assert len(planning_lines) == 1, _census_lines(caplog)


@pytest.mark.asyncio
async def test_planning_mode_lands_a_dict_payload_deferred_and_human_decomposed(stack: Stack):
    result = await stack.interceptor.submit_task(
        stack.root, title='Planned', description='d', planning_mode=True, metadata={'x_note': 1},
    )

    assert result['planning_mode'] is True, result
    row = await stack.row(str(result['task_id']))
    assert row['status'] == 'deferred'
    assert (row['metadata']['x_note'], row['metadata']['human_decomposed']) == (1, True)
