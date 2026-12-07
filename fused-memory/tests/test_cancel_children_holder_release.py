"""Boundary rows 36–47 of plans/cancel-with-children-prd.md §6: the cancel-children gate meets the follow-up holder.

A follow-up holder's held follow-ups are settled by the holder's release, not by a disposition
(PRD §4.3, "Held follow-ups of a follow-up holder"), and a late call on a holder honours
``release_holder`` (PRD §4.9). Every row drives the public MCP tools against the real stack
_fm_cancel_children_stack builds; nothing private is patched.
"""

from __future__ import annotations

import json
from collections.abc import AsyncIterator
from pathlib import Path
from typing import Any

import pytest
import pytest_asyncio
from _fm_cancel_children_stack import Stack, StackBuilder, StackFactory
from shared.cancel_dispositions import CoCancelledEntry, InvalidEntries, KeepEntry, parse_entries
from shared.followup_hold_records import (
    FOLLOWUP_HOLD_METADATA_KEY,
    FOLLOWUP_HOLDER_METADATA_KEY,
    FollowupHold,
    FollowupHolder,
    PromotionCause,
)

from fused_memory.backends.sqlite_task_backend import SqliteTaskBackend

pytestmark = pytest.mark.medium

_MINTED_AT = '2026-12-01T00:00:00+00:00'
_HELD_AT = '2026-12-02T00:00:00+00:00'


@pytest_asyncio.fixture
async def build_stack(tmp_path: Path) -> AsyncIterator[StackBuilder]:
    """StackFactory.build; every stack built is closed at teardown."""
    factory = StackFactory(tmp_path)
    try:
        yield factory.build
    finally:
        await factory.close()


async def _seed_holder(stack: Stack) -> str:
    marker = FollowupHolder(project_id=stack.project_id, minted_at=_MINTED_AT)
    return await stack.seed(
        'pending', 'Follow-up holder', {FOLLOWUP_HOLDER_METADATA_KEY: marker.model_dump(mode='json')},
    )


async def _seed_held(stack: Stack, holder: str, title: str) -> str:
    record = FollowupHold(holder=int(holder), held_at=_HELD_AT)
    return await stack.seed(
        'pending', title,
        {'source': 'agent-followup', FOLLOWUP_HOLD_METADATA_KEY: record.model_dump(mode='json', exclude_none=True)},
        dependencies=[holder],
    )


async def _seed_unheld(stack: Stack, holder: str) -> str:
    return await stack.seed('pending', 'D', dependencies=[holder])


def _dependencies(task: dict[str, Any]) -> list[str]:
    return [str(dependency) for dependency in task.get('dependencies') or ()]


def _hold_record(task: dict[str, Any]) -> FollowupHold:
    return FollowupHold.model_validate((task.get('metadata') or {})[FOLLOWUP_HOLD_METADATA_KEY])


async def _assert_promoted_by_release(stack: Stack, task_id: str, holder: str) -> None:
    task = await stack.read(task_id)
    assert holder not in _dependencies(task), task
    promoted = _hold_record(task).promoted
    assert promoted is not None, task
    assert promoted.by == PromotionCause.HUMAN
    assert promoted.ref == 'release_holder'


async def _assert_held(stack: Stack, task_id: str, holder: str) -> None:
    task = await stack.read(task_id)
    assert holder in _dependencies(task), task
    assert _hold_record(task).promoted is None, task


async def _entries(stack: Stack, task_id: str) -> list[tuple[type, str]]:
    task = await stack.read(task_id)
    entries = parse_entries((task.get('metadata') or {}).get('cancel_dispositions'))
    assert not isinstance(entries, InvalidEntries), entries
    return [(type(entry), entry.parent) for entry in entries]


async def _assert_kept_for(stack: Stack, task_id: str, holder: str) -> None:
    assert await _entries(stack, task_id) == [(KeepEntry, stack.ref(holder))]


async def _would_refuse_rows(stack: Stack) -> list[dict[str, Any]]:
    return await stack.journal_rows('cancel_children_would_refuse')


async def _status(stack: Stack, task_id: str) -> str:
    return (await stack.read(task_id))['status']


async def _cancel(stack: Stack, task_id: str, **args: Any) -> dict[str, Any]:
    return await stack.call('set_task_status', id=task_id, status='cancelled', **args)


# Rows 36–40: a holder's held follow-ups are in V but not in L (PRD §4.3).


@pytest.mark.asyncio
@pytest.mark.parametrize('enforce', [True, False])
async def test_a_holder_release_promotes_its_held_followups_without_dispositions(
    build_stack: StackBuilder, enforce: bool,
) -> None:
    stack = await build_stack(enforce=enforce)
    holder = await _seed_holder(stack)
    held = [await _seed_held(stack, holder, 'H1'), await _seed_held(stack, holder, 'H2')]

    result = await _cancel(stack, holder, release_holder=True)

    assert 'error' not in result, result
    assert 'executed' not in result, result
    assert await _status(stack, holder) == 'cancelled'
    for task_id in held:
        await _assert_promoted_by_release(stack, task_id, holder)
    assert await _would_refuse_rows(stack) == []


@pytest.mark.asyncio
@pytest.mark.parametrize('enforce', [True, False])
async def test_an_unreleased_holder_cancel_is_refused_by_holder_protection(
    build_stack: StackBuilder, enforce: bool,
) -> None:
    stack = await build_stack(enforce=enforce)
    holder = await _seed_holder(stack)
    held = [await _seed_held(stack, holder, 'H1'), await _seed_held(stack, holder, 'H2')]

    result = await _cancel(stack, holder)

    assert result.get('error') == 'followup_holder_protected', result
    assert result['held_count'] == 2
    assert result['attempted_status'] == 'cancelled'
    assert await _status(stack, holder) == 'pending'
    for task_id in held:
        await _assert_held(stack, task_id, holder)
    assert await _would_refuse_rows(stack) == []


@pytest.mark.asyncio
async def test_get_cancel_children_on_a_holder_lists_only_its_unheld_children(
    build_stack: StackBuilder,
) -> None:
    stack = await build_stack()
    holder = await _seed_holder(stack)
    await _seed_held(stack, holder, 'H')
    unheld = await _seed_unheld(stack, holder)

    view = await stack.call('get_cancel_children', id=holder)

    assert [row['id'] for row in view['children']] == [int(unheld)], view


@pytest.mark.asyncio
@pytest.mark.parametrize('enforce', [True, False])
async def test_a_holders_unheld_dependent_still_needs_a_disposition(
    build_stack: StackBuilder, enforce: bool,
) -> None:
    stack = await build_stack(enforce=enforce)
    holder = await _seed_holder(stack)
    held = await _seed_held(stack, holder, 'H')
    unheld = await _seed_unheld(stack, holder)

    result = await _cancel(stack, holder, release_holder=True)

    if enforce:
        assert result.get('error') == 'cancel_children_undispositioned', result
        assert result['undispositioned'] == [unheld]
        assert [row['id'] for row in result['children']] == [int(unheld)]
        assert await _status(stack, holder) == 'pending'
        await _assert_held(stack, held, holder)
    else:
        assert 'error' not in result, result
        assert await _status(stack, holder) == 'cancelled'
        [row] = await _would_refuse_rows(stack)
        assert json.loads(row['params'])['undispositioned'] == [unheld]
        await _assert_promoted_by_release(stack, held, holder)


@pytest.mark.asyncio
async def test_a_holder_release_with_a_map_stamps_the_unheld_child_and_promotes_the_held(
    build_stack: StackBuilder,
) -> None:
    stack = await build_stack(enforce=True)
    holder = await _seed_holder(stack)
    held = await _seed_held(stack, holder, 'H')
    unheld = await _seed_unheld(stack, holder)

    result = await _cancel(stack, holder, release_holder=True, children={unheld: {'action': 'keep'}})

    assert 'error' not in result, result
    assert result['executed'] == [{'child': unheld, 'action': 'keep', 'outcome': 'stamped'}]
    assert await _status(stack, holder) == 'cancelled'
    await _assert_kept_for(stack, unheld, holder)
    assert holder in _dependencies(await stack.read(unheld))
    await _assert_promoted_by_release(stack, held, holder)


# Rows 41–42: a late call on a holder honours release_holder (PRD §4.9).


async def _partly_released_holder(stack: Stack) -> tuple[str, str, str]:
    """A holder cancelled by a direct store write, standing for a release that stopped partway:
    its held follow-up is still held, and its unheld dependent is undispositioned."""
    holder = await _seed_holder(stack)
    held = await _seed_held(stack, holder, 'H')
    unheld = await _seed_unheld(stack, holder)
    await stack.backend.set_task_status(holder, 'cancelled', stack.root)
    return holder, held, unheld


@pytest.mark.asyncio
async def test_a_late_call_with_release_holder_finishes_the_release(build_stack: StackBuilder) -> None:
    stack = await build_stack(enforce=True)
    holder, held, unheld = await _partly_released_holder(stack)

    result = await _cancel(stack, holder, release_holder=True, children={unheld: {'action': 'keep'}})

    assert 'error' not in result, result
    assert result['late_disposition'] is True, result
    assert result['no_op'] is True, result
    assert result['executed'] == [{'child': unheld, 'action': 'keep', 'outcome': 'stamped'}]
    await _assert_kept_for(stack, unheld, holder)
    await _assert_promoted_by_release(stack, held, holder)
    assert await _status(stack, holder) == 'cancelled'


@pytest.mark.asyncio
async def test_a_late_call_without_release_holder_leaves_the_held_followups_held(
    build_stack: StackBuilder,
) -> None:
    stack = await build_stack(enforce=True)
    holder, held, unheld = await _partly_released_holder(stack)

    result = await _cancel(stack, holder, children={unheld: {'action': 'keep'}})

    assert 'error' not in result, result
    assert result['late_disposition'] is True, result
    await _assert_kept_for(stack, unheld, holder)
    await _assert_held(stack, held, holder)


# Rows 43–47: what the gate still checks on a holder (PRD §4.3, §4.9, §4.10).


@pytest.mark.asyncio
async def test_an_unreleased_cancel_of_a_holder_with_an_unheld_dependent_meets_the_gate_first(
    build_stack: StackBuilder,
) -> None:
    stack = await build_stack(enforce=True)
    holder = await _seed_holder(stack)
    held = await _seed_held(stack, holder, 'H')
    unheld = await _seed_unheld(stack, holder)
    keep = {unheld: {'action': 'keep'}}

    bare = await _cancel(stack, holder)

    assert bare.get('error') == 'cancel_children_undispositioned', bare
    assert bare['undispositioned'] == [unheld]

    mapped = await _cancel(stack, holder, children=keep)

    assert mapped.get('error') == 'followup_holder_protected', mapped
    assert mapped['executed'] == [{'child': unheld, 'action': 'keep', 'outcome': 'stamped'}]
    await _assert_kept_for(stack, unheld, holder)
    assert await _status(stack, holder) == 'pending'
    await _assert_held(stack, held, holder)

    released = await _cancel(stack, holder, release_holder=True, children=keep)

    assert 'error' not in released, released
    assert released['executed'] == [{'child': unheld, 'action': 'keep', 'outcome': 'unchanged'}]
    await _assert_promoted_by_release(stack, held, holder)


@pytest.mark.asyncio
async def test_in_observe_mode_holder_protection_refuses_a_holder_with_an_unheld_dependent(
    build_stack: StackBuilder,
) -> None:
    stack = await build_stack(enforce=False)
    holder = await _seed_holder(stack)
    held = await _seed_held(stack, holder, 'H')
    await _seed_unheld(stack, holder)

    result = await _cancel(stack, holder)

    assert result.get('error') == 'followup_holder_protected', result
    assert 'executed' not in result, result
    assert await _status(stack, holder) == 'pending'
    await _assert_held(stack, held, holder)
    assert await _would_refuse_rows(stack) == []


@pytest.mark.asyncio
async def test_a_release_may_name_a_held_followup(build_stack: StackBuilder) -> None:
    stack = await build_stack(enforce=True)
    holder = await _seed_holder(stack)
    held = await _seed_held(stack, holder, 'H')

    result = await _cancel(stack, holder, release_holder=True, children={held: {'action': 'keep'}})

    assert 'error' not in result, result
    assert result['executed'] == [{'child': held, 'action': 'keep', 'outcome': 'stamped'}]
    await _assert_kept_for(stack, held, holder)
    await _assert_promoted_by_release(stack, held, holder)


class _UpdateFailingBackend(SqliteTaskBackend):
    """A real store whose update_task raises for the tasks in ``fail_update_for``."""

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        super().__init__(*args, **kwargs)
        self.fail_update_for: set[str] = set()

    async def update_task(self, task_id: str, project_root: str, *args: Any, **kwargs: Any) -> Any:
        if task_id in self.fail_update_for:
            raise RuntimeError(f'injected update_task failure for task {task_id}')
        return await super().update_task(task_id, project_root, *args, **kwargs)


@pytest.mark.asyncio
async def test_a_late_release_that_stops_partway_answers_late_with_its_warning(
    build_stack: StackBuilder,
) -> None:
    stack = await build_stack(enforce=True, backend_factory=_UpdateFailingBackend)
    backend = stack.backend
    assert isinstance(backend, _UpdateFailingBackend)
    holder, held, unheld = await _partly_released_holder(stack)
    backend.fail_update_for.add(held)

    result = await _cancel(stack, holder, release_holder=True, children={unheld: {'action': 'keep'}})

    assert 'error' not in result, result
    assert result['late_disposition'] is True, result
    assert result['no_op'] is True, result
    assert result['executed'] == [{'child': unheld, 'action': 'keep', 'outcome': 'stamped'}]
    assert result['post_write_warnings'] == [
        {'stage': 'release_holder', 'error': f'injected update_task failure for task {held}'},
    ]
    await _assert_held(stack, held, holder)

    backend.fail_update_for.clear()
    assert 'error' not in await _cancel(stack, holder, release_holder=True)
    await _assert_promoted_by_release(stack, held, holder)


@pytest.mark.asyncio
async def test_a_held_followup_cancelled_in_a_batch_with_its_holder_is_stamped_co_cancelled(
    build_stack: StackBuilder,
) -> None:
    stack = await build_stack(enforce=True)
    holder = await _seed_holder(stack)
    held = await _seed_held(stack, holder, 'H')

    result = await _cancel(stack, f'{holder},{held}', release_holder=True)

    assert result['success'] is True, result
    assert await _status(stack, holder) == 'cancelled'
    assert await _status(stack, held) == 'cancelled'
    assert await _entries(stack, held) == [(CoCancelledEntry, stack.ref(holder))]
