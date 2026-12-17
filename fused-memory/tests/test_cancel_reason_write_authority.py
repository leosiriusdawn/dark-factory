"""metadata.cancel_reason has one writer: the status write (task 14074).

Contract: docs/task-authoring.md §8 and §9; plans/cancel-with-children-prd.md, the task-8264
amendment. Only set_task_status/commit_planning entering ``cancelled`` stamp the record and only
leaving ``cancelled`` clears it. update_task (every metadata mode) and the audit-trail rotation
may not add, alter or remove it; an unchanged echo passes, as the deferral floor's does. Every
row drives the public MCP, interceptor and backend seams against the real stack
_fm_cancel_children_stack builds; nothing private is patched.
"""

from __future__ import annotations

import json
from collections.abc import AsyncIterator
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pytest
import pytest_asyncio
from _fm_cancel_children_stack import Stack, StackBuilder, StackFactory
from _out_of_band_task_writes import write_task_out_of_band
from shared.cancel_dispositions import (
    CancelReason,
    CancelReasonKind,
    legacy_reason,
    parse_reason_record,
    reason_record_to_json,
    stamp_reason,
)

from fused_memory.backends.task_backend_errors import CancelReasonWriteAuthorityError

pytestmark = pytest.mark.medium

_CANCELLER = 'claude-task-14074-tester'
_MODES = ['merge', 'additive', 'replace']


@pytest_asyncio.fixture
async def build_stack(tmp_path: Path) -> AsyncIterator[StackBuilder]:
    """StackFactory.build; every stack built is closed at teardown."""
    factory = StackFactory(tmp_path)
    try:
        yield factory.build
    finally:
        await factory.close()


@pytest_asyncio.fixture
async def stack(build_stack: StackBuilder) -> Stack:
    built = await build_stack(reason_enforce=True)
    # A landed update_task over MCP re-embeds the task in the curator's Qdrant corpus
    # (TaskInterceptor.update_task); these rows judge the metadata floor, not the corpus.
    built.config.curator.enabled = False
    return built


def _sorted_json(value: object) -> str:
    return json.dumps(value, sort_keys=True)


def _legacy_record() -> dict[str, Any]:
    return reason_record_to_json(
        legacy_reason(
            legacy_keys=('x_cancel_reason',),
            stamped_at=datetime(2026, 12, 15, tzinfo=UTC),
            stamped_by='migrate-cancel-reasons',
        )
    )


async def _metadata(stack: Stack, task_id: str) -> dict[str, Any]:
    return (await stack.read(task_id)).get('metadata') or {}


async def _cancelled_with_moot(stack: Stack, title: str) -> tuple[str, dict[str, Any]]:
    task_id = await stack.seed('pending', title, {'x_note': 'kept'})
    result = await stack.interceptor.set_task_status(
        task_id, 'cancelled', stack.root, agent_id=_CANCELLER,
        cancel_reason={'kind': 'moot', 'note': 'gone'},
    )
    assert result.get('error') is None, result
    return task_id, await _metadata(stack, task_id)


def _assert_write_authority(result: Any, task_id: str) -> None:
    assert result['success'] is False, result
    assert result['error'] == 'cancel_reason_write_authority', result
    assert result['error_type'] == 'CancelReasonWriteAuthority', result
    assert result['path'] == 'metadata.cancel_reason', result
    assert result['task_id'] == task_id, result


# --- update_task over MCP -------------------------------------------------------------


@pytest.mark.asyncio
@pytest.mark.parametrize('mode', _MODES)
async def test_update_task_cannot_alter_a_stamped_record(stack: Stack, mode: str) -> None:
    task_id, metadata = await _cancelled_with_moot(stack, f'alter {mode}')
    altered = {**metadata['cancel_reason'], 'note': 'rewritten'}
    payload = {**metadata, 'cancel_reason': altered} if mode == 'replace' else {'cancel_reason': altered}

    result = await stack.call('update_task', id=task_id, metadata=payload, metadata_mode=mode)

    _assert_write_authority(result, task_id)
    assert (await _metadata(stack, task_id))['cancel_reason'] == metadata['cancel_reason']


@pytest.mark.asyncio
async def test_update_task_cannot_forge_a_legacy_record_on_a_live_row(stack: Stack) -> None:
    task_id = await stack.seed('pending', 'forge')

    result = await stack.call(
        'update_task', id=task_id, metadata={'cancel_reason': _legacy_record()}, metadata_mode='merge',
    )

    _assert_write_authority(result, task_id)
    assert 'cancel_reason' not in await _metadata(stack, task_id)


@pytest.mark.asyncio
async def test_update_task_cannot_stamp_a_legacy_record_on_a_cancelled_row(stack: Stack) -> None:
    # The reverse of the pre-14074 migration premise: the restamp now has its own seam.
    task_id = await stack.seed('cancelled', 'legacy', {'x_cancel_reason': 'old text', 'files': ['a']})

    result = await stack.call(
        'update_task', id=task_id, metadata={'cancel_reason': _legacy_record()}, metadata_mode='merge',
    )

    _assert_write_authority(result, task_id)
    assert 'cancel_reason' not in await _metadata(stack, task_id)


@pytest.mark.asyncio
async def test_update_task_cannot_remove_a_record(stack: Stack) -> None:
    task_id, metadata = await _cancelled_with_moot(stack, 'remove')
    without = {k: v for k, v in metadata.items() if k != 'cancel_reason'}

    nulled = await stack.call(
        'update_task', id=task_id, metadata={'cancel_reason': None}, metadata_mode='merge',
    )
    dropped = await stack.call('update_task', id=task_id, metadata=without, metadata_mode='replace')

    _assert_write_authority(nulled, task_id)
    _assert_write_authority(dropped, task_id)
    assert (await _metadata(stack, task_id))['cancel_reason'] == metadata['cancel_reason']


@pytest.mark.asyncio
async def test_update_task_cannot_change_pre_gate_free_text(stack: Stack) -> None:
    task_id = await stack.seed('cancelled', 'free text', {'cancel_reason': 'old text'})

    result = await stack.call(
        'update_task', id=task_id, metadata={'cancel_reason': 'new text'}, metadata_mode='merge',
    )

    _assert_write_authority(result, task_id)
    assert (await _metadata(stack, task_id))['cancel_reason'] == 'old text'


@pytest.mark.asyncio
@pytest.mark.parametrize('mode', _MODES)
async def test_update_task_echo_of_the_stored_record_lands(stack: Stack, mode: str) -> None:
    task_id, metadata = await _cancelled_with_moot(stack, f'echo {mode}')
    echoed = {**metadata, f'x_echo_{mode}': 'written'}

    result = await stack.call('update_task', id=task_id, metadata=echoed, metadata_mode=mode)

    assert result.get('error') is None, result
    after = await _metadata(stack, task_id)
    assert _sorted_json(after['cancel_reason']) == _sorted_json(metadata['cancel_reason'])
    assert after[f'x_echo_{mode}'] == 'written'


# --- the backend's own writers --------------------------------------------------------


@pytest.mark.asyncio
async def test_backend_update_task_raises_the_typed_refusal(stack: Stack) -> None:
    task_id, metadata = await _cancelled_with_moot(stack, 'backend')
    altered = {**metadata['cancel_reason'], 'note': 'rewritten'}

    with pytest.raises(CancelReasonWriteAuthorityError):
        await stack.backend.update_task(
            task_id, project_root=stack.root,
            metadata=json.dumps({'cancel_reason': altered}), metadata_mode='merge',
        )

    assert (await _metadata(stack, task_id))['cancel_reason'] == metadata['cancel_reason']


@pytest.mark.asyncio
async def test_rewrite_audit_trail_carries_the_record(stack: Stack) -> None:
    task_id, metadata = await _cancelled_with_moot(stack, 'rotation')
    without = {k: v for k, v in metadata.items() if k != 'cancel_reason'}
    altered = {**metadata, 'cancel_reason': {**metadata['cancel_reason'], 'note': 'rewritten'}}

    await stack.backend.rewrite_audit_trail(task_id, stack.root, description=None, metadata=metadata)
    assert (await _metadata(stack, task_id))['cancel_reason'] == metadata['cancel_reason']
    with pytest.raises(CancelReasonWriteAuthorityError):
        await stack.backend.rewrite_audit_trail(task_id, stack.root, description=None, metadata=without)
    with pytest.raises(CancelReasonWriteAuthorityError):
        await stack.backend.rewrite_audit_trail(task_id, stack.root, description=None, metadata=altered)
    assert (await _metadata(stack, task_id))['cancel_reason'] == metadata['cancel_reason']


# --- submit_task: a task is born without one ----------------------------------------


def _moot_record() -> dict[str, Any]:
    return reason_record_to_json(
        stamp_reason(
            CancelReason(kind=CancelReasonKind.MOOT),
            stamped_at=datetime(2026, 12, 15, tzinfo=UTC),
            stamped_by=_CANCELLER,
        )
    )


@pytest.mark.asyncio
@pytest.mark.parametrize('planning_mode', [True, False])
@pytest.mark.parametrize('carried', ['record', 'free-text'])
async def test_submit_task_refuses_a_caller_cancel_reason(
    stack: Stack, planning_mode: bool, carried: str,
) -> None:
    value = _moot_record() if carried == 'record' else 'cancelled before birth'
    before = len((await stack.interceptor.get_tasks(stack.root))['tasks'])

    result = await stack.call(
        'submit_task', title=f'born cancelled {carried}', description='forged reason',
        planning_mode=planning_mode, metadata={'cancel_reason': value},
    )

    assert result.get('error') == 'cancel_reason_write_authority', result
    assert result['path'] == 'metadata.cancel_reason'
    assert 'ticket' not in result
    assert len((await stack.interceptor.get_tasks(stack.root))['tasks']) == before


# --- the guarded migration seam: stamp_legacy_cancel_reason ---------------------------

_MIGRATION = 'migrate-cancel-reasons'
_EVENT_PEEK = 1000


async def _stamp(stack: Stack, task_id: str) -> dict[str, Any]:
    return await stack.call('stamp_legacy_cancel_reason', id=task_id, agent_id=_MIGRATION)


async def _pre_gate_cancelled(stack: Stack) -> str:
    return await stack.seed(
        'cancelled', 'pre-gate',
        {'cancel_reason': 'subsumed by #8949', 'x_subsumed_by': [8949], 'files': ['a']},
    )


def _assert_refused(result: dict[str, Any], task_id: str, reason_code: str) -> None:
    assert result['success'] is False, result
    assert result['error'] == 'legacy_cancel_reason_refused', result
    assert result['reason_code'] == reason_code, result
    assert result['task_id'] == task_id, result


@pytest.mark.asyncio
async def test_the_seam_stamps_a_legacy_record_and_moves_free_text_aside(stack: Stack) -> None:
    task_id = await _pre_gate_cancelled(stack)

    result = await _stamp(stack, task_id)

    assert result['success'] is True, result
    assert result['stamped'] is True, result
    record = parse_reason_record(result['cancel_reason'])
    assert record.kind == CancelReasonKind.LEGACY
    assert record.legacy_keys == ('x_cancel_reason', 'x_subsumed_by')
    assert record.stamped_by == _MIGRATION
    assert result['moved'] == {'x_cancel_reason': 'subsumed by #8949'}
    metadata = await _metadata(stack, task_id)
    assert metadata['x_cancel_reason'] == 'subsumed by #8949'
    assert metadata['cancel_reason'] == result['cancel_reason']
    assert metadata['files'] == ['a']
    assert metadata['x_subsumed_by'] == [8949]


@pytest.mark.asyncio
async def test_the_seam_leaves_a_stamped_record_alone(stack: Stack) -> None:
    task_id, metadata = await _cancelled_with_moot(stack, 'already stamped')

    result = await _stamp(stack, task_id)

    assert result['success'] is True, result
    assert result['stamped'] is False, result
    assert await _metadata(stack, task_id) == metadata


@pytest.mark.asyncio
async def test_the_seam_refuses_a_row_that_is_not_cancelled(stack: Stack) -> None:
    task_id = await stack.seed('pending', 'live', {'cancel_reason': 'free text'})
    before = await stack.read(task_id)

    result = await _stamp(stack, task_id)

    _assert_refused(result, task_id, 'not_cancelled')
    assert await stack.read(task_id) == before


@pytest.mark.asyncio
async def test_the_seam_refuses_unreadable_metadata(stack: Stack) -> None:
    task_id = await stack.seed('cancelled', 'corrupt')
    write_task_out_of_band(stack.root, task_id, metadata='{not json')

    result = await _stamp(stack, task_id)

    _assert_refused(result, task_id, 'metadata_unreadable')


@pytest.mark.asyncio
async def test_the_seam_stamps_a_row_whose_metadata_column_is_empty(stack: Stack) -> None:
    # The seam judges the row on the blob it decodes and writes from that same blob, so an
    # empty column (which reads as {}) is stamped, never answered with an untyped corrupt-blob error.
    task_id = await stack.seed('cancelled', 'empty column')
    write_task_out_of_band(stack.root, task_id, metadata='')

    result = await _stamp(stack, task_id)

    assert result['success'] is True, result
    assert result['stamped'] is True, result
    assert parse_reason_record(result['cancel_reason']).legacy_keys == ()
    assert await _metadata(stack, task_id) == {'cancel_reason': result['cancel_reason']}


@pytest.mark.asyncio
async def test_the_seam_emits_no_event(stack: Stack) -> None:
    # The row's status does not change, so a stamp is not a task event: a migration run
    # stamps hundreds of rows and must not flood reconciliation.
    task_id = await _pre_gate_cancelled(stack)
    before = await stack.event_buffer.peek_buffered(stack.project_id, _EVENT_PEEK)

    result = await _stamp(stack, task_id)

    assert result['stamped'] is True, result
    after = await stack.event_buffer.peek_buffered(stack.project_id, _EVENT_PEEK)
    assert [event.type for event in after] == [event.type for event in before]


@pytest.mark.asyncio
async def test_the_seam_answers_an_unknown_id_with_an_error(stack: Stack) -> None:
    result = await _stamp(stack, '99999')

    assert result['error_type'] == 'TaskmasterError', result
    assert 'No tasks found for ID(s): 99999' in result['error'], result
    assert 'stamped' not in result


@pytest.mark.asyncio
async def test_a_second_stamp_is_a_no_op(stack: Stack) -> None:
    task_id = await _pre_gate_cancelled(stack)
    await _stamp(stack, task_id)
    stamped = await _metadata(stack, task_id)

    again = await _stamp(stack, task_id)

    assert again['success'] is True, again
    assert again['stamped'] is False, again
    assert await _metadata(stack, task_id) == stamped


@pytest.mark.asyncio
async def test_a_reopen_clears_the_legacy_record_and_keeps_the_moved_text(stack: Stack) -> None:
    task_id = await _pre_gate_cancelled(stack)
    await _stamp(stack, task_id)

    reopened = await stack.interceptor.set_task_status(
        task_id, 'pending', stack.root, reopen_reason='still needed', agent_id=_CANCELLER,
    )

    assert reopened.get('error') is None, reopened
    metadata = await _metadata(stack, task_id)
    assert 'cancel_reason' not in metadata
    assert metadata['x_cancel_reason'] == 'subsumed by #8949'
