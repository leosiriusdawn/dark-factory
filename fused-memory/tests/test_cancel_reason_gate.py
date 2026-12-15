"""A cancel says why: the write-time cancel_reason gate (task 8264).

Contract: plans/cancel-with-children-prd.md, the task-8264 amendment; prose in
docs/task-authoring.md §9. Every row drives the public interceptor and MCP seams against the
real stack _fm_cancel_children_stack builds; nothing private is patched.
"""

from __future__ import annotations

from collections.abc import AsyncIterator
from datetime import datetime
from pathlib import Path
from typing import Any

import pytest
import pytest_asyncio
from _fm_cancel_children_stack import Stack, StackBuilder, StackFactory
from shared.cancel_dispositions import CALLER_REASON_KINDS

pytestmark = pytest.mark.medium

_CANCELLER = 'claude-task-8264-tester'
_ACCEPTED_KINDS = sorted(kind.value for kind in CALLER_REASON_KINDS)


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
    return await build_stack(reason_enforce=True)


async def _cancel(stack: Stack, task_id: str, **args: Any) -> dict[str, Any]:
    return await stack.interceptor.set_task_status(
        task_id, 'cancelled', stack.root, agent_id=_CANCELLER, **args,
    )


async def _metadata(stack: Stack, task_id: str) -> dict[str, Any]:
    return (await stack.read(task_id)).get('metadata') or {}


async def _assert_untouched(stack: Stack, task_id: str, status: str = 'pending') -> None:
    task = await stack.read(task_id)
    assert task['status'] == status
    assert 'cancel_reason' not in (task.get('metadata') or {})


def _assert_invalid(result: dict[str, Any], reason_code: str) -> None:
    assert result['success'] is False, result
    assert result['error'] == 'cancel_reason_invalid', result
    assert result['error_type'] == 'CancelReasonInvalid', result
    assert result['reason_code'] == reason_code, result
    assert result['accepted_kinds'] == _ACCEPTED_KINDS, result


def _assert_required(result: dict[str, Any], task_id: str) -> None:
    assert result['success'] is False, result
    assert result['error'] == 'cancel_reason_required', result
    assert result['error_type'] == 'CancelReasonRequired', result
    assert result['task_id'] == task_id, result
    assert result['accepted_kinds'] == _ACCEPTED_KINDS, result


# --- the parent's own reason, one id -------------------------------------------


@pytest.mark.asyncio
async def test_a_bare_cancel_is_refused_and_writes_nothing(stack: Stack) -> None:
    task_id = await stack.seed('pending', 'T')

    result = await _cancel(stack, task_id)

    _assert_required(result, task_id)
    await _assert_untouched(stack, task_id)


@pytest.mark.asyncio
async def test_a_duplicate_of_reason_is_stamped_and_echoed(stack: Stack) -> None:
    task_id = await stack.seed('pending', 'T')
    original = await stack.seed('pending', 'O')

    result = await _cancel(
        stack, task_id, cancel_reason={'kind': 'duplicate_of', 'target': int(original)},
    )

    assert 'error' not in result, result
    stored = (await _metadata(stack, task_id))['cancel_reason']
    assert result['cancel_reason'] == stored
    assert (stored['kind'], stored['target'], stored['stamped_by']) == (
        'duplicate_of', int(original), _CANCELLER,
    )
    assert datetime.fromisoformat(stored['stamped_at']).tzinfo is not None
    assert (await stack.read(task_id))['status'] == 'cancelled'


@pytest.mark.asyncio
async def test_a_superseded_by_reason_reads_its_superseders_from_the_call(stack: Stack) -> None:
    task_id = await stack.seed('pending', 'T')
    superseder = await stack.seed('pending', 'S')

    result = await _cancel(
        stack, task_id, cancel_reason={'kind': 'superseded_by'}, superseded_by=[int(superseder)],
    )

    assert 'error' not in result, result
    metadata = await _metadata(stack, task_id)
    assert metadata['superseded_by'] == [int(superseder)]
    assert metadata['cancel_reason']['kind'] == 'superseded_by'
    assert 'target' not in metadata['cancel_reason']


@pytest.mark.asyncio
async def test_a_wont_fix_note_is_stored(stack: Stack) -> None:
    task_id = await stack.seed('pending', 'T')

    result = await _cancel(stack, task_id, cancel_reason={'kind': 'wont_fix', 'note': 'by design'})

    assert 'error' not in result, result
    assert (await _metadata(stack, task_id))['cancel_reason']['note'] == 'by design'


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ('reason', 'reason_code'),
    [
        pytest.param({'kind': 'legacy'}, 'server_only_kind', id='legacy'),
        pytest.param({'kind': 'abandoned'}, 'unknown_kind', id='out-of-enum'),
        pytest.param({'kind': 'folded_into', 'target': 999_999}, 'target_not_found', id='no-target'),
    ],
)
async def test_an_invalid_reason_is_refused_and_writes_nothing(
    stack: Stack, reason: dict[str, Any], reason_code: str,
) -> None:
    task_id = await stack.seed('pending', 'T')

    result = await _cancel(stack, task_id, cancel_reason=reason)

    _assert_invalid(result, reason_code)
    await _assert_untouched(stack, task_id)


@pytest.mark.asyncio
async def test_a_cancelled_target_is_refused(stack: Stack) -> None:
    task_id = await stack.seed('pending', 'T')
    gone = await stack.seed('cancelled', 'G')

    result = await _cancel(stack, task_id, cancel_reason={'kind': 'duplicate_of', 'target': int(gone)})

    _assert_invalid(result, 'target_cancelled')
    await _assert_untouched(stack, task_id)


@pytest.mark.asyncio
async def test_a_reason_on_a_non_cancel_is_refused(stack: Stack) -> None:
    task_id = await stack.seed('blocked', 'T')

    result = await stack.interceptor.set_task_status(
        task_id, 'pending', stack.root, agent_id=_CANCELLER, cancel_reason={'kind': 'moot'},
    )

    _assert_invalid(result, 'status_not_cancelled')
    await _assert_untouched(stack, task_id, 'blocked')


@pytest.mark.asyncio
async def test_a_repeat_bare_cancel_of_a_cancelled_task_is_a_no_op(stack: Stack) -> None:
    task_id = await stack.seed('pending', 'T')
    await _cancel(stack, task_id, cancel_reason={'kind': 'moot'})
    stored = (await _metadata(stack, task_id))['cancel_reason']

    repeat = await _cancel(stack, task_id)

    assert repeat.get('error') is None, repeat
    assert 'cancel_reason' not in repeat
    assert (await _metadata(stack, task_id))['cancel_reason'] == stored


@pytest.mark.asyncio
async def test_a_subtask_cancel_without_a_reason_is_refused(stack: Stack) -> None:
    parent = await stack.seed('pending', 'P')
    await stack.seed('pending', 'C', dependencies=[parent])

    result = await _cancel(stack, f'{parent}.1')

    _assert_required(result, f'{parent}.1')
    assert (await stack.read(parent))['status'] == 'pending'


@pytest.mark.asyncio
async def test_a_refusal_is_journalled_as_a_failed_status_write(stack: Stack) -> None:
    task_id = await stack.seed('pending', 'T')

    await _cancel(stack, task_id)
    await _cancel(stack, task_id, cancel_reason={'kind': 'nope'})

    rows = await stack.journal_rows('set_task_status')
    assert [row['success'] for row in rows] == [0, 0], rows
    assert 'cancel_reason_required' in rows[0]['error']
    assert 'cancel_reason_invalid' in rows[1]['error']
    assert 'unknown_kind' in rows[1]['error']


# --- the shipped value: enforcement off ------------------------------------------


@pytest.mark.asyncio
async def test_with_enforcement_off_a_bare_cancel_lands_with_no_reason(
    build_stack: StackBuilder,
) -> None:
    stack = await build_stack()
    task_id = await stack.seed('pending', 'T')

    result = await _cancel(stack, task_id)

    assert result.get('error') is None, result
    assert 'cancel_reason' not in result
    task = await stack.read(task_id)
    assert task['status'] == 'cancelled'
    assert 'cancel_reason' not in (task.get('metadata') or {})


@pytest.mark.asyncio
async def test_with_enforcement_off_a_supplied_reason_is_still_checked_and_stamped(
    build_stack: StackBuilder,
) -> None:
    stack = await build_stack()
    refused = await stack.seed('pending', 'R')
    stamped = await stack.seed('pending', 'S')

    invalid = await _cancel(stack, refused, cancel_reason={'kind': 'legacy'})
    valid = await _cancel(stack, stamped, cancel_reason={'kind': 'false_positive'})

    _assert_invalid(invalid, 'server_only_kind')
    await _assert_untouched(stack, refused)
    assert valid['cancel_reason']['kind'] == 'false_positive'
    assert (await _metadata(stack, stamped))['cancel_reason'] == valid['cancel_reason']
