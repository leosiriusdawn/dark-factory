"""A cancel says why: the write-time cancel_reason gate (task 8264).

Contract: plans/cancel-with-children-prd.md, the task-8264 amendment; prose in
docs/task-authoring.md §9. Every row drives the public interceptor and MCP seams against the
real stack _fm_cancel_children_stack builds; nothing private is patched.
"""

from __future__ import annotations

import json
from collections.abc import AsyncIterator
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pytest
import pytest_asyncio
from _fm_cancel_children_stack import Stack, StackBuilder, StackFactory
from shared.cancel_dispositions import (
    CALLER_REASON_KINDS,
    CancelReasonKind,
    legacy_reason,
    parse_reason_record,
    reason_record_to_json,
)

from fused_memory.config.reload import apply_reload
from fused_memory.config.schema import FusedMemoryConfig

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
@pytest.mark.defect('followup:8264:esc-8264-1-gate-tidy')
async def test_a_reasonless_subtask_cancel_gets_the_dotted_id_refusal(stack: Stack) -> None:
    """A dotted id is refused by the store for being dotted, so a reason would never help:
    the caller must get that refusal, not cancel_reason_required."""
    parent = await stack.seed('pending', 'P')

    result = await stack.call(
        'set_task_status', id=f'{parent}.1', status='cancelled', agent_id=_CANCELLER,
    )

    assert result['error_type'] == 'TaskmasterError', result
    assert 'dotted task ids are not supported' in result['error'], result
    assert result['error'] != 'cancel_reason_required', result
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


@pytest.mark.asyncio
async def test_a_live_reload_of_the_leaf_binds_the_next_cancel(build_stack: StackBuilder) -> None:
    stack = await build_stack()
    before, during, after = [await stack.seed('pending', name) for name in 'BDA']

    def reload_enforce(enforce: bool) -> None:
        fresh = FusedMemoryConfig()
        fresh.cancel_reason.enforce = enforce
        apply_reload(stack.config, fresh)

    landed_off = await _cancel(stack, before)
    reload_enforce(True)
    refused_on = await _cancel(stack, during)
    reload_enforce(False)
    landed_again = await _cancel(stack, after)

    assert landed_off.get('error') is None, landed_off
    _assert_required(refused_on, during)
    await _assert_untouched(stack, during)
    assert landed_again.get('error') is None, landed_again
    assert (await stack.read(after))['status'] == 'cancelled'


# --- the children gate: refused before any child write -----------------------------


@dataclass(frozen=True)
class StoreSnapshot:
    statuses: dict[str, str]
    edges: dict[int, list[int]]
    stamped: frozenset[str]


async def _snapshot(stack: Stack) -> StoreSnapshot:
    tasks = (await stack.backend.get_tasks(stack.root))['tasks']
    return StoreSnapshot(
        statuses={str(task['id']): task['status'] for task in tasks},
        edges=await stack.backend.get_dependency_edges(stack.root),
        stamped=frozenset(
            str(task['id']) for task in tasks
            if {'cancel_dispositions', 'cancel_reason'} & set(task.get('metadata') or {})
        ),
    )


async def _assert_nothing_written(stack: Stack, before: StoreSnapshot, parent: str) -> None:
    assert await _snapshot(stack) == before
    assert before.stamped == frozenset()
    assert [
        event for event in await stack.events('task_status_changed')
        if event.payload.get('task_id') == parent
    ] == []


@pytest.mark.asyncio
async def test_a_children_map_without_a_reason_is_refused_before_any_child_write(
    stack: Stack,
) -> None:
    parent = await stack.seed('pending', 'P')
    child = await stack.seed('pending', 'C1', dependencies=[parent])
    before = await _snapshot(stack)

    result = await _cancel(stack, parent, children={child: {'action': 'keep'}})

    _assert_required(result, parent)
    await _assert_nothing_written(stack, before, parent)


@pytest.mark.asyncio
async def test_fold_and_moot_children_carry_the_reason_their_disposition_gives(
    stack: Stack,
) -> None:
    parent = await stack.seed('pending', 'P')
    superseder = await stack.seed('pending', 'S')
    folded = await stack.seed('pending', 'C1', {'spawned_from': int(parent)})
    mooted = await stack.seed('pending', 'C2', dependencies=[parent])

    result = await _cancel(
        stack, parent,
        children={
            folded: {'action': 'fold', 'into': int(superseder), 'reason': 'r1'},
            mooted: {'action': 'moot', 'reason': 'r2'},
        },
        cancel_reason={'kind': 'superseded_by'},
        superseded_by=[int(superseder)],
    )

    assert result.get('error') is None, result
    assert (await _metadata(stack, parent))['cancel_reason']['kind'] == 'superseded_by'
    fold_reason = (await _metadata(stack, folded))['cancel_reason']
    assert (fold_reason['kind'], fold_reason['target'], fold_reason['note']) == (
        'folded_into', int(superseder), 'r1',
    )
    moot_reason = (await _metadata(stack, mooted))['cancel_reason']
    assert (moot_reason['kind'], moot_reason['note']) == ('moot', 'r2')


@pytest.mark.asyncio
async def test_a_late_call_needs_no_reason_and_its_moot_child_gets_one(stack: Stack) -> None:
    parent = await stack.seed('pending', 'P')
    child = await stack.seed('pending', 'C2', dependencies=[parent])
    await stack.backend.set_task_status(parent, 'cancelled', stack.root)

    result = await _cancel(stack, parent, children={child: {'action': 'moot', 'reason': 'gone'}})

    assert result['success'] is True, result
    assert result['late_disposition'] is True, result
    child_task = await stack.read(child)
    assert child_task['status'] == 'cancelled'
    assert child_task['metadata']['cancel_reason']['kind'] == 'moot'
    assert 'cancel_reason' not in (await _metadata(stack, parent))


# --- comma-separated calls -----------------------------------------------------------


def _per_id(result: dict[str, Any]) -> dict[str, dict[str, Any]]:
    return {entry['task_id']: entry['result'] for entry in result['results']}


@pytest.mark.asyncio
async def test_one_reason_stamps_every_id_of_a_batch(stack: Stack) -> None:
    first = await stack.seed('pending', 'A')
    second = await stack.seed('pending', 'B')

    result = await _cancel(stack, f'{first},{second}', cancel_reason={'kind': 'wont_fix'})

    assert result['success'] is True, result
    for task_id in (first, second):
        assert (await _metadata(stack, task_id))['cancel_reason']['kind'] == 'wont_fix'
        assert _per_id(result)[task_id]['cancel_reason']['kind'] == 'wont_fix'


@pytest.mark.asyncio
async def test_a_batch_without_a_reason_is_refused_per_id(stack: Stack) -> None:
    first = await stack.seed('pending', 'A')
    second = await stack.seed('pending', 'B')

    result = await _cancel(stack, f'{first},{second}')

    assert result['success'] is False, result
    for task_id, per_id in _per_id(result).items():
        _assert_required(per_id, task_id)
        await _assert_untouched(stack, task_id)


@pytest.mark.asyncio
async def test_a_batch_reason_may_not_target_a_member(stack: Stack) -> None:
    first = await stack.seed('pending', 'A')
    second = await stack.seed('pending', 'B')

    result = await _cancel(
        stack, f'{first},{second}', cancel_reason={'kind': 'folded_into', 'target': int(first)},
    )

    _assert_invalid(result, 'target_is_task')
    await _assert_untouched(stack, first)
    await _assert_untouched(stack, second)


# --- leaving cancelled -----------------------------------------------------------------


@pytest.mark.asyncio
async def test_a_reopen_clears_the_cancel_reason(stack: Stack) -> None:
    task_id = await stack.seed('pending', 'T')
    await _cancel(stack, task_id, cancel_reason={'kind': 'moot'})

    reopened = await stack.interceptor.set_task_status(
        task_id, 'pending', stack.root, reopen_reason='still needed', agent_id=_CANCELLER,
    )

    assert reopened.get('error') is None, reopened
    task = await stack.read(task_id)
    assert task['status'] == 'pending'
    assert 'cancel_reason' not in (task.get('metadata') or {})



@pytest.mark.asyncio
async def test_a_reopen_keeps_a_pre_gate_free_text_cancel_reason(stack: Stack) -> None:
    text = 'subsumed by #8949 (gui-backend nu)'
    task_id = await stack.seed('cancelled', 'T', {'cancel_reason': text})

    reopened = await stack.interceptor.set_task_status(
        task_id, 'pending', stack.root, reopen_reason='still needed', agent_id=_CANCELLER,
    )

    assert reopened.get('error') is None, reopened
    task = await stack.read(task_id)
    assert task['status'] == 'pending'
    assert (task.get('metadata') or {})['cancel_reason'] == text


@pytest.mark.asyncio
async def test_a_reasoned_cancel_of_a_reopened_row_moves_its_free_text_aside(stack: Stack) -> None:
    text = 'subsumed by #8949 (gui-backend nu)'
    task_id = await stack.seed('cancelled', 'T', {'cancel_reason': text})
    await stack.interceptor.set_task_status(
        task_id, 'pending', stack.root, reopen_reason='still needed', agent_id=_CANCELLER,
    )

    result = await _cancel(stack, task_id, cancel_reason={'kind': 'moot'})

    assert result.get('error') is None, result
    metadata = await _metadata(stack, task_id)
    assert metadata['x_cancel_reason'] == text
    assert metadata['cancel_reason'] == result['cancel_reason']
    assert parse_reason_record(metadata['cancel_reason']).kind is CancelReasonKind.MOOT


@pytest.mark.asyncio
async def test_free_text_beside_a_differing_x_cancel_reason_moves_to_the_next_free_key(
    stack: Stack,
) -> None:
    task_id = await stack.seed('pending', 'T', {'cancel_reason': 'free text', 'x_cancel_reason': 'other text'})

    result = await _cancel(stack, task_id, cancel_reason={'kind': 'moot'})

    assert result.get('error') is None, result
    metadata = await _metadata(stack, task_id)
    assert (metadata['x_cancel_reason'], metadata['x_cancel_reason_2']) == ('other text', 'free text')
    assert parse_reason_record(metadata['cancel_reason']).kind is CancelReasonKind.MOOT


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ('stored', 'preserved'),
    [
        pytest.param(None, None, id='null'),
        pytest.param({'kind': 'moot'}, '{"kind": "moot"}', id='unstamped-dict'),
    ],
)
async def test_a_stored_cancel_reason_that_is_not_a_record_never_refuses_a_reasoned_cancel(
    stack: Stack, stored: object, preserved: str | None,
) -> None:
    task_id = await stack.seed('pending', 'T')
    written = await stack.interceptor.update_task(
        task_id, stack.root, metadata=json.dumps({'cancel_reason': stored}),
        metadata_mode='merge', agent_id=_CANCELLER,
    )
    assert written.get('error') is None, written

    result = await _cancel(stack, task_id, cancel_reason={'kind': 'moot'})

    assert result.get('error') is None, result
    task = await stack.read(task_id)
    assert task['status'] == 'cancelled'
    metadata = task.get('metadata') or {}
    assert parse_reason_record(metadata['cancel_reason']).kind is CancelReasonKind.MOOT
    assert metadata.get('x_cancel_reason') == preserved


@pytest.mark.asyncio
async def test_a_children_map_cancel_over_a_parent_with_colliding_free_text_cancels_both(
    stack: Stack,
) -> None:
    parent = await stack.seed('pending', 'P', {'cancel_reason': 'free text', 'x_cancel_reason': 'other text'})
    child = await stack.seed('pending', 'C2', dependencies=[parent])

    result = await _cancel(
        stack, parent, children={child: {'action': 'moot', 'reason': 'gone'}},
        cancel_reason={'kind': 'moot'},
    )

    assert result.get('error') is None, result
    assert (await stack.read(parent))['status'] == 'cancelled'
    assert (await stack.read(child))['status'] == 'cancelled'
    assert (await _metadata(stack, parent))['x_cancel_reason_2'] == 'free text'

# --- the MCP surface ----------------------------------------------------------------------


@pytest.mark.asyncio
async def test_the_set_task_status_tool_forwards_the_reason(stack: Stack) -> None:
    task_id = await stack.seed('pending', 'T')

    result = await stack.call(
        'set_task_status', id=task_id, status='cancelled', cancel_reason={'kind': 'moot'},
        agent_id=_CANCELLER,
    )

    assert result['cancel_reason']['kind'] == 'moot', result
    assert (await _metadata(stack, task_id))['cancel_reason'] == result['cancel_reason']


async def _planned(stack: Stack, *titles: str) -> list[str]:
    born = [
        await stack.call(
            'submit_task', title=title, description=f'{title} body', planning_mode=True,
            agent_id=_CANCELLER,
        )
        for title in titles
    ]
    assert all(task.get('status') == 'deferred' for task in born), born
    return [str(task['task_id']) for task in born]


@pytest.mark.asyncio
async def test_commit_planning_forwards_the_reason_to_every_id(stack: Stack) -> None:
    planned = await _planned(stack, 'planned A', 'planned B')

    result = await stack.call(
        'commit_planning', task_ids=','.join(planned), target_status='cancelled',
        cancel_reason={'kind': 'moot'},
    )

    assert result['success'] is True, result
    for task_id in planned:
        assert (await _metadata(stack, task_id))['cancel_reason']['kind'] == 'moot'


@pytest.mark.asyncio
async def test_commit_planning_without_a_reason_is_refused_per_id(stack: Stack) -> None:
    planned = await _planned(stack, 'planned A', 'planned B')

    result = await stack.call(
        'commit_planning', task_ids=','.join(planned), target_status='cancelled',
    )

    assert result['success'] is False, result
    refusals = json.dumps(result)
    assert refusals.count('cancel_reason_required') >= len(planned), result
    for task_id in planned:
        assert (await stack.read(task_id))['status'] == 'deferred'


# --- the migration's premise -----------------------------------------------------------


@pytest.mark.asyncio
async def test_a_legacy_record_merges_onto_a_cancelled_task(stack: Stack) -> None:
    task_id = await stack.seed('cancelled', 'T', {'x_cancel_reason': 'old text', 'files': ['a']})
    record = reason_record_to_json(
        legacy_reason(
            legacy_keys=('x_cancel_reason',),
            stamped_at=datetime(2026, 12, 15, tzinfo=UTC),
            stamped_by='migrate-cancel-reasons',
        )
    )

    result = await stack.interceptor.update_task(
        task_id, stack.root, metadata=json.dumps({'cancel_reason': record}),
        metadata_mode='merge', agent_id='migrate-cancel-reasons',
    )

    assert result.get('error') is None, result
    metadata = await _metadata(stack, task_id)
    stored = parse_reason_record(metadata['cancel_reason'])
    assert (stored.kind, stored.legacy_keys) == (CancelReasonKind.LEGACY, ('x_cancel_reason',))
    assert metadata['x_cancel_reason'] == 'old text'
    assert metadata['files'] == ['a']
