"""resolve_issue refuses the auto-watcher and executor a close of a cancel-children residue record.

Task 12940, over real HTTP against conftest's ``serve_escalation_mcp``. A residue
record is the one ``cancel_backstop`` files per cancelled parent whose children were
never dispositioned; only a human running ``/cancel-with-children <parent> --late``
disposes them. A ``stale_task_scoped`` close quoting ``status=cancelled`` of the L2
holding it used to cascade-close the record with its children undecided.
"""

from __future__ import annotations

from pathlib import Path
from typing import Any, Unpack

import pytest
from _escalation_http import CapabilityKwargs, escalation_http_call
from _escalation_seed import seed_cancel_children_residue, seed_escalation

from escalation.authority import COORDINATOR_IDENTITY, EXECUTOR_IDENTITY, ClassSwitch
from escalation.models import Escalation
from escalation.policy_state import set_class_state
from escalation.queue import EscalationQueue

pytestmark = [pytest.mark.asyncio, pytest.mark.medium]

_REFUSED = 'cancel_children_residue_requires_late_disposition'
_WATCHER_HEADERS: CapabilityKwargs = {'levels': '0,1', 'identity': 'orchestrator-escalation-watcher-auto'}
_STALE = 'stale_task_scoped'
_PARENT = '91001'
_CANCELLED = f'get_task {_PARENT}: status=cancelled'


@pytest.fixture
def served(tmp_path: Path, serve_escalation_mcp) -> tuple[str, EscalationQueue]:
    base_url, _port, queue = serve_escalation_mcp(tmp_path / 'escalations')
    return base_url, queue


async def _promote_alone(base_url: str, member: Escalation) -> str:
    """The id of the 1-member L2 the auto skill's residue recipe mints for *member*."""
    result = await escalation_http_call(
        base_url, 'promote_to_l2', **_WATCHER_HEADERS,
        task_id=member.task_id, agent_role='escalation-watcher-auto', member_ids=[member.id],
        root_cause=f'cancel-children-residue:{member.task_id}',
        evidence=f'Undispositioned children of cancelled task {member.task_id}.',
        options=[f'A: run /cancel-with-children {member.task_id} --late, then close_only', 'B: something else'],
        summary=f'cancel-children residue: parent {member.task_id}',
        category='scope_violation', severity='blocking',
    )
    assert result.get('status') == 'created', result
    return result['id']


async def _resolve(
    base_url: str, escalation_id: str, *, action: str = 'close_only', **headers: Unpack[CapabilityKwargs],
) -> dict[str, Any]:
    return await escalation_http_call(
        base_url, 'resolve_issue', **headers,
        escalation_id=escalation_id, action=action, resolution=_CANCELLED,
        resolution_class='benign',
    )


def _status(queue: EscalationQueue, escalation_id: str) -> tuple[int, str]:
    record = queue.get(escalation_id)
    assert record is not None, escalation_id
    return record.level, record.status


@pytest.mark.defect('followup:12874:cfb0141262b23c83')
async def test_the_watcher_cannot_stale_close_the_l2_holding_a_residue(served):
    base_url, queue = served
    residue = seed_cancel_children_residue(queue, _PARENT)
    l2_id = await _promote_alone(base_url, residue)

    result = await _resolve(base_url, l2_id, **_WATCHER_HEADERS)

    assert result.get('code') == _REFUSED, result
    assert result['cancel_children_residue'] == [{'escalation_id': residue.id, 'task_id': _PARENT}]
    assert _status(queue, l2_id) == (2, 'pending')
    assert _status(queue, residue.id) == (1, 'pending')


@pytest.mark.parametrize('action', ['close_only', 'resume', 'restart', 'abandon'])
async def test_the_watcher_cannot_archive_the_residue_record_itself(served, action):
    base_url, queue = served
    residue = seed_cancel_children_residue(queue, _PARENT)

    result = await _resolve(base_url, residue.id, action=action, **_WATCHER_HEADERS)

    assert result.get('code') == _REFUSED, result
    assert _status(queue, residue.id) == (1, 'pending')


async def _residue_and_its_l2(base_url: str, queue: EscalationQueue, target: str) -> tuple[Escalation, str]:
    """The seeded residue record and the id *target* names: its 1-member L2, or the record itself."""
    residue = seed_cancel_children_residue(queue, _PARENT)
    l2_id = await _promote_alone(base_url, residue)
    set_class_state(queue.queue_dir, _STALE, ClassSwitch.LIVE)
    return residue, l2_id if target == 'l2' else residue.id


@pytest.mark.parametrize('target', ['l2', 'l1'])
async def test_the_executor_cannot_claim_a_residue_so_the_coordinator_is_never_held_off(served, target):
    base_url, queue = served
    residue, subject = await _residue_and_its_l2(base_url, queue, target)

    claimed = await escalation_http_call(
        base_url, 'claim_policy_class', identity=EXECUTOR_IDENTITY,
        escalation_id=subject, policy_class=_STALE,
    )

    assert claimed.get('code') == _REFUSED, claimed
    assert claimed['cancel_children_residue'] == [{'escalation_id': residue.id, 'task_id': _PARENT}]
    unclaimed = queue.get(subject)
    assert unclaimed is not None and unclaimed.claimed_by is None, unclaimed
    closed = await _resolve(base_url, subject, identity=COORDINATOR_IDENTITY)
    assert 'error' not in closed, closed
    assert _status(queue, residue.id)[1] != 'pending'


@pytest.mark.parametrize('target', ['l2', 'l1'])
async def test_the_executor_cannot_stale_close_a_residue_it_already_holds_a_claim_on(served, target):
    """A claim stamped before the claim gate existed still buys no close."""
    base_url, queue = served
    residue, subject = await _residue_and_its_l2(base_url, queue, target)
    queue.claim_policy_class(subject, policy_class=_STALE, claimed_by=EXECUTOR_IDENTITY, refuse=lambda _: None)

    result = await _resolve(base_url, subject, identity=EXECUTOR_IDENTITY)

    assert result.get('code') == _REFUSED, result
    assert _status(queue, subject)[1] == 'pending'
    assert _status(queue, residue.id) == (1, 'pending')


async def test_the_watcher_may_still_park_a_residue_record(served):
    """Park keeps the record open, so the gate's position after park's early return exempts it."""
    base_url, queue = served
    residue = seed_cancel_children_residue(queue, _PARENT)

    result = await _resolve(base_url, residue.id, action='park', **_WATCHER_HEADERS)

    assert 'error' not in result, result
    parked = queue.get(residue.id)
    assert parked is not None
    assert (parked.level, parked.status) == (2, 'pending')
    assert parked.cancel_children == residue.cancel_children


@pytest.mark.parametrize('identity', [None, COORDINATOR_IDENTITY])
async def test_a_human_seat_closes_the_residue_l2_and_its_cascade(served, identity):
    base_url, queue = served
    residue = seed_cancel_children_residue(queue, _PARENT)
    l2_id = await _promote_alone(base_url, residue)

    result = await _resolve(base_url, l2_id, identity=identity)

    assert 'error' not in result, result
    assert _status(queue, residue.id)[1] != 'pending'


async def test_the_gate_keys_on_cancel_children_not_on_the_category(served):
    base_url, queue = served
    ordinary = seed_escalation(queue, level=1, task_id=_PARENT, category='scope_violation')
    l2_id = await _promote_alone(base_url, ordinary)

    result = await _resolve(base_url, l2_id, **_WATCHER_HEADERS)

    assert 'error' not in result, result
    assert _status(queue, l2_id)[1] != 'pending'


async def test_an_already_closed_residue_no_longer_blocks_its_l2(served):
    base_url, queue = served
    residue = seed_cancel_children_residue(queue, _PARENT)
    l2_id = await _promote_alone(base_url, residue)
    closed = await _resolve(base_url, residue.id)
    assert 'error' not in closed, closed

    result = await _resolve(base_url, l2_id, **_WATCHER_HEADERS)

    assert 'error' not in result, result
    assert _status(queue, l2_id)[1] != 'pending'
