"""A restart or abandon ruled on an alarm filed under a per-task sentinel acts on the record's target_task_id.

The target is read by ``escalation/src/escalation/ruling_target.py::ruling_target``.
Each filer's own entry point files the record onto a real queue, and
resolve_issue on a real escalation server rules on it.
"""

from __future__ import annotations

import types
from collections.abc import Awaitable, Callable, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import pytest
from escalation.abandon_children import AbandonDispositions, Clear
from escalation.action_effects import WORKFLOW_ABANDON, WORKFLOW_RESTART
from escalation.models import Escalation
from escalation.queue import EscalationQueue
from escalation.ruling_target import ruled_task_ids
from escalation.server import create_server
from fastmcp import Client

from orchestrator.queued_work_claim import storm_escape_l1, storm_escape_sentinel
from orchestrator.recovery_emission import (
    RECOVERY_VETO_STREAK_SENTINEL_PREFIX,
    LeaveReason,
    RecoverySite,
    emit_recovery_veto_streak_escalation,
)
from orchestrator.sentinel_l1 import file_sentinel_l1
from orchestrator.zero_progress_requeue import (
    ZERO_PROGRESS_SENTINEL_PREFIX,
    emit_zero_progress_requeue_alert,
)

pytestmark = pytest.mark.medium


@dataclass(frozen=True)
class _Filer:
    name: str
    #: Files one alarm for the task id onto the queue; returns the sentinel it was filed under.
    file: Callable[[EscalationQueue, str], Awaitable[str]]


async def _file_zero_progress(queue: EscalationQueue, task_id: str) -> str:
    filed = await emit_zero_progress_requeue_alert(
        escalation_queue=queue,
        event_store=None,
        task_id=task_id,
        streak=5,
        threshold=5,
        span_seconds=3600.0,
        min_span_seconds=900.0,
        block_reason='warm_lane_pool_hard_down',
        block_phase='plan',
    )
    assert filed is True, 'rig fault: the zero-progress alarm was not filed'
    return f'{ZERO_PROGRESS_SENTINEL_PREFIX}{task_id}'


ZERO_PROGRESS = _Filer('zero_progress', _file_zero_progress)



async def _file_recovery_veto_streak(queue: EscalationQueue, task_id: str) -> str:
    filed = emit_recovery_veto_streak_escalation(
        escalation_queue=queue,
        task_id=task_id,
        site=RecoverySite.reconcile_sweep,
        streak=3,
        threshold=3,
        span_seconds=1800.0,
        min_span_seconds=1500.0,
        reason=LeaveReason.escalation_pinned,
        shape='in-progress|false|on_main|true|-',
        escalation_ids={'queue_handoff': [f'esc-{task_id}-1'], 'dead_l0': [], 'non_pinning': []},
        human_parked=False,
        suppress_human_parked=True,
    )
    assert filed is True, 'rig fault: the recovery-veto-streak alarm was not filed'
    return f'{RECOVERY_VETO_STREAK_SENTINEL_PREFIX}{task_id}'


RECOVERY_VETO_STREAK = _Filer('recovery_veto_streak', _file_recovery_veto_streak)



async def _file_storm_escape(queue: EscalationQueue, task_id: str) -> str:
    file_sentinel_l1(queue, storm_escape_l1(task_id, 3))
    return storm_escape_sentinel(task_id)


STORM_ESCAPE = _Filer('storm_escape', _file_storm_escape)

FILERS = [ZERO_PROGRESS, RECOVERY_VETO_STREAK, STORM_ESCAPE]


@pytest.fixture(params=FILERS, ids=lambda f: f.name)
def filer(request: pytest.FixtureRequest) -> _Filer:
    return request.param


@pytest.fixture
def queue(tmp_path: Path) -> EscalationQueue:
    return EscalationQueue(tmp_path / 'esc')


async def _filed(queue: EscalationQueue, filer: _Filer, task_id: str) -> Escalation:
    sentinel = await filer.file(queue, task_id)
    pending = queue.get_by_task(sentinel, status='pending')
    assert len(pending) == 1, pending
    return pending[0]


async def _rule(
    queue: EscalationQueue, escalation_id: str, action: str, harness: Any = None,
) -> dict[str, Any]:
    server = create_server(queue, harness=harness, startup_sweep=False)
    async with Client(server) as client:
        result = await client.call_tool(
            'resolve_issue',
            {
                'escalation_id': escalation_id,
                'resolution': f'{action} it',
                'action': action,
                'resolution_class': 'actionable',
            },
        )
    assert result.structured_content is not None
    return result.structured_content


@pytest.mark.asyncio
@pytest.mark.defect('explore:20261217T212553:2')
async def test_the_filed_alarm_targets_its_real_task(queue, filer):
    sentinel = await filer.file(queue, '42')
    [rec] = queue.get_by_task(sentinel, status='pending')

    assert rec.task_id == sentinel
    assert rec.target_task_id == '42'
    for disposition in (WORKFLOW_RESTART, WORKFLOW_ABANDON):
        assert ruled_task_ids(disposition, rec, [rec]) == ['42']


@pytest.mark.defect('explore:20261217T212553:2')
@pytest.mark.asyncio
async def test_a_restart_ruled_on_it_is_applied(queue, filer):
    rec = await _filed(queue, filer, '42')

    result = await _rule(queue, rec.id, 'restart')

    assert 'code' not in result, result
    assert result['status'] == 'resolved', result
    assert result['resolution_action'] == 'restart', result


@pytest.mark.defect('explore:20261217T212553:2')
@pytest.mark.asyncio
async def test_an_abandon_ruled_on_it_reaches_the_real_task(queue, filer):
    rec = await _filed(queue, filer, '42')
    probed: list[tuple[str, ...]] = []

    def probe(task_ids: Sequence[str], dispositions: AbandonDispositions) -> Clear:
        probed.append(tuple(task_ids))
        return Clear()

    result = await _rule(
        queue, rec.id, 'abandon', harness=types.SimpleNamespace(cancel_children_blocker=probe),
    )

    assert 'code' not in result, result
    assert probed == [('42',)]


@pytest.mark.defect('explore:20261217T212553:2')
@pytest.mark.asyncio
async def test_a_restart_on_an_l2_over_two_alarms_is_applied(queue, filer):
    first = await _filed(queue, filer, '42')
    second = await _filed(queue, filer, '43')
    # promote_to_l2 mints the head under the first sentinel: every member is
    # filed under a role in escalation.authority.PROMOTE_SENTINEL_BOUND_ROLES.
    server = create_server(queue, startup_sweep=False)
    async with Client(server) as client:
        promoted = await client.call_tool(
            'promote_to_l2',
            {
                'task_id': first.task_id,
                'agent_role': 'escalation-watcher-auto',
                'member_ids': [first.id, second.id],
                'root_cause': f'{filer.name}:42+43',
                'evidence': 'two alarms',
                'options': ['restart'],
                'summary': 'two alarms',
                'category': 'risk_identified',
            },
        )
    assert promoted.structured_content is not None
    assert promoted.structured_content.get('status') == 'created', promoted.structured_content
    head = queue.get(promoted.structured_content['id'])
    assert head is not None and head.level == 2 and head.members == [first.id, second.id]

    assert ruled_task_ids(WORKFLOW_RESTART, head, [head, first, second]) == ['42', '43']

    result = await _rule(queue, head.id, 'restart')

    assert 'code' not in result, result
    assert result['status'] == 'resolved', result
    assert result['resolution_action'] == 'restart', result
    for member in (first, second):
        archived = queue.get(member.id)
        assert archived is not None
        assert archived.status == 'resolved', archived
