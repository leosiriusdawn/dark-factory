"""A task's stored priority never holds 'pinned' (task 9938).

PRD plans/priority-at-later-gates-prd.md row 20 / D5: 'pinned' is an effective-only tier, so
submit_task and update_task refuse it with a message naming set_task_priority_override(pinned=True),
and the task backend refuses it again as the only writer of the priority column. Each row is
driven over a real SQLite store, ticket store and interceptor.
"""

from __future__ import annotations

from typing import Any

import pytest
from _submit_stack import Stack
from _submit_stack import curator_creates as curator_creates
from _submit_stack import passthrough_main_checkout as passthrough_main_checkout
from _submit_stack import stack as stack

from fused_memory.backends.task_backend_errors import PinnedPriorityRefusedError
from fused_memory.models.scope import resolve_project_id

pytestmark = pytest.mark.medium


def _assert_refused(result: Any, task_id: str | None) -> None:
    assert result['success'] is False, result
    assert result['error'] == 'pinned_priority_refused', result
    assert result['task_id'] == task_id, result
    assert 'set_task_priority_override(pinned=True)' in result['hint'], result


@pytest.mark.asyncio
async def test_submit_task_refuses_pinned_before_a_ticket_is_written(
    stack: Stack, curator_creates: list[Any],
) -> None:
    result = await stack.call('submit_task', title='t', description='d', priority='pinned')

    _assert_refused(result, None)
    assert 'ticket' not in result
    assert await stack.ticket_store.list_tickets(resolve_project_id(stack.root)) == []
    assert await stack.task_count() == 0


@pytest.mark.asyncio
async def test_submit_task_in_planning_mode_refuses_pinned(stack: Stack) -> None:
    result = await stack.call(
        'submit_task', title='t', description='d', priority='pinned', planning_mode=True,
    )

    _assert_refused(result, None)
    assert await stack.task_count() == 0


@pytest.mark.asyncio
async def test_update_task_refuses_pinned_and_keeps_the_stored_priority(stack: Stack) -> None:
    tid = await stack.seed('t', {}, priority='low')

    result = await stack.call('update_task', id=tid, priority='pinned')

    _assert_refused(result, tid)
    assert (await stack.row(tid))['priority'] == 'low'


@pytest.mark.asyncio
async def test_backend_add_task_refuses_pinned(stack: Stack) -> None:
    with pytest.raises(PinnedPriorityRefusedError) as excinfo:
        await stack.backend.add_task(
            project_root=stack.root, title='direct', description='d', priority='pinned',
        )

    _assert_refused(excinfo.value.to_error_dict(), None)
    assert await stack.task_count() == 0


@pytest.mark.asyncio
async def test_backend_update_task_refuses_pinned(stack: Stack) -> None:
    tid = await stack.seed('t', {}, priority='low')

    with pytest.raises(PinnedPriorityRefusedError):
        await stack.backend.update_task(task_id=tid, project_root=stack.root, priority='pinned')

    assert (await stack.row(tid))['priority'] == 'low'


@pytest.mark.asyncio
async def test_only_pinned_is_judged(stack: Stack) -> None:
    tid = await stack.seed('t', {}, priority='low')

    result = await stack.call('update_task', id=tid, priority='high')

    assert result.get('success') is not False, result
    assert (await stack.row(tid))['priority'] == 'high'
