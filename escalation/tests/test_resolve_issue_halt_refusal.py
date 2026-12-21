"""resolve_issue refuses the auto-watcher and executor a close of a merge-halt record.

Task 14655, over real HTTP against conftest's ``serve_escalation_mcp``. A record in a
merge-halt category (``wip_conflict``, ``unmerged_state``, ``stash_failed``) owns the
merge-queue halt, and resolving it unhalts the queue. A ``stale_task_scoped`` close
quoting ``status=done`` of the WIP-recovery subject, of the L2 holding the record or of
the record itself, used to archive it and unhalt the queue with no human ruling.
"""

from __future__ import annotations

from typing import Any, Unpack

import pytest
from _close_refusal_http import (
    STALE,
    level_and_status,
    promote_l2,
    resolve,
    served_queue,
)
from _escalation_http import WATCHER_CAPABILITY, CapabilityKwargs, escalation_http_call
from _escalation_seed import seed_cancel_children_residue, seed_escalation

from escalation.authority import COORDINATOR_IDENTITY, EXECUTOR_IDENTITY, ClassSwitch
from escalation.models import Escalation
from escalation.policy_state import set_class_state
from escalation.queue import EscalationQueue

pytestmark = [pytest.mark.asyncio, pytest.mark.medium]

_REFUSED = 'merge_halt_record_requires_human'
_RESIDUE_REFUSED = 'cancel_children_residue_requires_late_disposition'
_SUBJECT = '4838'
_DONE = f'get_task {_SUBJECT}: status=done'

served = pytest.fixture(served_queue)


def _seed_halt(queue: EscalationQueue, category: str = 'wip_conflict') -> Escalation:
    return seed_escalation(
        queue, level=1, task_id=_SUBJECT, category=category, agent_role='orchestrator',
    )


async def _promote_alone(base_url: str, member: Escalation, category: str) -> str:
    """The id of the watcher's 1-member stale-subject L2 of *category* holding *member*."""
    return await promote_l2(
        base_url, [member], category=category,
        root_cause=f'stale:{member.task_id}',
        evidence=f'Task {member.task_id} reads status=done.',
        options=['A: close_only as stale_task_scoped', 'B: something else'],
        summary=f'stale subject: task {member.task_id}',
    )


async def _resolve(
    base_url: str, escalation_id: str, *, action: str = 'close_only', **capability: Unpack[CapabilityKwargs],
) -> dict[str, Any]:
    return await resolve(base_url, escalation_id, resolution=_DONE, action=action, **capability)


@pytest.mark.defect('followup:4838:halt-owner-l2-autoclose')
@pytest.mark.parametrize('l2_category', ['wip_conflict', 'task_failure'])
async def test_the_watcher_cannot_stale_close_the_l2_holding_a_halt_record(served, l2_category):
    """The cascade member's category decides, not the L2's own, which promote_to_l2's caller picks."""
    base_url, queue = served
    halt = _seed_halt(queue)
    l2_id = await _promote_alone(base_url, halt, l2_category)

    result = await _resolve(base_url, l2_id, **WATCHER_CAPABILITY)

    assert result.get('code') == _REFUSED, result
    # A halt-category L2 is itself a halt record, so it is named ahead of its cascade member.
    named_l2 = [{'escalation_id': l2_id, 'task_id': _SUBJECT, 'category': l2_category}]
    assert result['merge_halt_records'] == [
        *(named_l2 if l2_category == 'wip_conflict' else []),
        {'escalation_id': halt.id, 'task_id': _SUBJECT, 'category': 'wip_conflict'},
    ]
    assert level_and_status(queue, l2_id) == (2, 'pending')
    assert level_and_status(queue, halt.id) == (1, 'pending')


@pytest.mark.parametrize(
    ('action', 'category'),
    [
        ('close_only', 'wip_conflict'),
        ('resume', 'wip_conflict'),
        ('restart', 'wip_conflict'),
        ('abandon', 'wip_conflict'),
        ('close_only', 'unmerged_state'),
        ('close_only', 'stash_failed'),
    ],
)
async def test_the_watcher_cannot_archive_the_halt_record_itself(served, action, category):
    base_url, queue = served
    halt = _seed_halt(queue, category)

    result = await _resolve(base_url, halt.id, action=action, **WATCHER_CAPABILITY)

    assert result.get('code') == _REFUSED, result
    assert level_and_status(queue, halt.id) == (1, 'pending')


async def _halt_and_its_l2(base_url: str, queue: EscalationQueue, target: str) -> tuple[Escalation, str]:
    """The seeded halt record and the id *target* names: its 1-member L2, or the record itself."""
    halt = _seed_halt(queue)
    l2_id = await _promote_alone(base_url, halt, 'task_failure')
    set_class_state(queue.queue_dir, STALE, ClassSwitch.LIVE)
    return halt, l2_id if target == 'l2' else halt.id


@pytest.mark.parametrize('target', ['l2', 'l1'])
async def test_the_executor_cannot_claim_a_halt_record_so_the_coordinator_is_never_held_off(served, target):
    base_url, queue = served
    halt, subject = await _halt_and_its_l2(base_url, queue, target)

    claimed = await escalation_http_call(
        base_url, 'claim_policy_class', identity=EXECUTOR_IDENTITY,
        escalation_id=subject, policy_class=STALE,
    )

    assert claimed.get('code') == _REFUSED, claimed
    assert claimed['merge_halt_records'] == [
        {'escalation_id': halt.id, 'task_id': _SUBJECT, 'category': 'wip_conflict'},
    ]
    unclaimed = queue.get(subject)
    assert unclaimed is not None and unclaimed.claimed_by is None, unclaimed
    closed = await _resolve(base_url, subject, identity=COORDINATOR_IDENTITY)
    assert 'error' not in closed, closed
    assert level_and_status(queue, halt.id)[1] != 'pending'


@pytest.mark.parametrize('target', ['l2', 'l1'])
async def test_the_executor_cannot_stale_close_a_halt_record_it_already_holds_a_claim_on(served, target):
    """A claim stamped before the claim gate existed still buys no close."""
    base_url, queue = served
    halt, subject = await _halt_and_its_l2(base_url, queue, target)
    queue.claim_policy_class(subject, policy_class=STALE, claimed_by=EXECUTOR_IDENTITY, refuse=lambda _: None)

    result = await _resolve(base_url, subject, identity=EXECUTOR_IDENTITY)

    assert result.get('code') == _REFUSED, result
    assert level_and_status(queue, subject)[1] == 'pending'
    assert level_and_status(queue, halt.id) == (1, 'pending')


async def test_the_watcher_may_still_park_a_halt_record(served):
    """Park keeps the record open and does not unhalt, so the gate's position after park's early return exempts it."""
    base_url, queue = served
    halt = _seed_halt(queue)

    result = await _resolve(base_url, halt.id, action='park', **WATCHER_CAPABILITY)

    assert 'error' not in result, result
    assert level_and_status(queue, halt.id) == (2, 'pending')


@pytest.mark.parametrize('identity', [None, COORDINATOR_IDENTITY])
async def test_a_human_seat_closes_the_halt_l2_and_its_cascade(served, identity):
    base_url, queue = served
    halt = _seed_halt(queue)
    l2_id = await _promote_alone(base_url, halt, 'task_failure')

    result = await _resolve(base_url, l2_id, identity=identity)

    assert 'error' not in result, result
    assert level_and_status(queue, halt.id)[1] != 'pending'


@pytest.mark.parametrize('category', ['worktree_rebase_conflict', 'cleanup_needed'])
async def test_the_gate_keys_on_the_halt_categories(served, category):
    base_url, queue = served
    ordinary = _seed_halt(queue, category)
    l2_id = await _promote_alone(base_url, ordinary, 'task_failure')

    result = await _resolve(base_url, l2_id, **WATCHER_CAPABILITY)

    assert 'error' not in result, result
    assert level_and_status(queue, l2_id)[1] != 'pending'


async def test_an_already_closed_halt_record_no_longer_blocks_its_l2(served):
    base_url, queue = served
    halt = _seed_halt(queue)
    l2_id = await _promote_alone(base_url, halt, 'task_failure')
    closed = await _resolve(base_url, halt.id)
    assert 'error' not in closed, closed

    result = await _resolve(base_url, l2_id, **WATCHER_CAPABILITY)

    assert 'error' not in result, result
    assert level_and_status(queue, l2_id)[1] != 'pending'


async def test_a_residue_member_is_refused_ahead_of_a_halt_member(served):
    """automated_seat_close_refusal walks its policies in order, and the first refusal names only its own records."""
    base_url, queue = served
    residue = seed_cancel_children_residue(queue, '91001')
    halt = _seed_halt(queue)
    l2_id = await promote_l2(
        base_url, [residue, halt], category='task_failure',
        root_cause='stale:91001+4838', evidence='Both subjects read terminal.',
        options=['A: close_only as stale_task_scoped', 'B: something else'],
        summary='stale subjects: tasks 91001 and 4838',
    )

    result = await _resolve(base_url, l2_id, **WATCHER_CAPABILITY)

    assert result.get('code') == _RESIDUE_REFUSED, result
    assert result['cancel_children_residue'] == [{'escalation_id': residue.id, 'task_id': '91001'}]
    assert 'merge_halt_records' not in result, result
    assert level_and_status(queue, residue.id) == (1, 'pending')
    assert level_and_status(queue, halt.id) == (1, 'pending')
