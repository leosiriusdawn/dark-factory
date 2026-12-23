"""resolve_issue on a record filed under a harness sentinel (task 14098).

A progress-stall record is filed under ``__progress_stall__<id>``, which names
no store task. A restart or abandon ruled on it acts on its ``target_task_id``;
a park is refused with ``park_on_sentinel_subject`` (a sentinel record never
holds its task); a restart or abandon on a record with no target is refused
with ``ruling_names_no_task``. Every refusal leaves the record untouched.

Driven through the public tool surface; observed through ``queue.get`` and the
resolve callback.
"""

from __future__ import annotations

import types
from collections.abc import Sequence
from pathlib import Path
from typing import Any

import pytest
from _escalation_seed import seed_escalation
from _resolve_issue_call import call_resolve_issue

from escalation.abandon_children import AbandonDispositions, Clear
from escalation.models import Escalation, ResolutionEvent
from escalation.queue import EscalationQueue
from escalation.server import create_server

pytestmark = [pytest.mark.asyncio, pytest.mark.medium]

STALL_42 = '__progress_stall__42'


def _stall(queue: EscalationQueue, task: str, *, target: bool) -> Escalation:
    return seed_escalation(
        queue, level=1, task_id=f'__progress_stall__{task}',
        agent_role='orchestrator-progress-age', category='workflow_progress_stalled',
        summary=f'Task {task} recorded no runs.db event',
        target_task_id=task if target else None,
    )


@pytest.fixture
def queue(tmp_path: Path) -> EscalationQueue:
    return EscalationQueue(tmp_path / 'esc')


@pytest.fixture
def server(queue: EscalationQueue):
    return create_server(queue)


@pytest.fixture
def fired(queue: EscalationQueue) -> list[ResolutionEvent]:
    calls: list[ResolutionEvent] = []
    queue.set_resolve_callback(calls.append)
    return calls


async def _rule(server: Any, rec: Escalation, action: str) -> dict[str, Any]:
    return await call_resolve_issue(
        server, escalation_id=rec.id, resolution=f'{action} it', action=action,
        resolution_class='actionable',
    )


def _assert_untouched(queue: EscalationQueue, rec: Escalation, *, level: int) -> None:
    stored = queue.get(rec.id)
    assert stored is not None
    assert stored.status == 'pending'
    assert stored.level == level
    assert stored.resolution_action is None


class TestAnUntargetedStallRecord:
    @pytest.mark.parametrize('action', ['restart', 'abandon'])
    async def test_a_teardown_is_refused_as_naming_no_task(self, queue, server, fired, action):
        rec = _stall(queue, '42', target=False)

        result = await _rule(server, rec, action)

        assert result.get('code') == 'ruling_names_no_task', result
        assert rec.id in result['error']
        assert STALL_42 in result['error']
        assert result['escalation_id'] == rec.id
        assert result['records'] == [
            {'escalation_id': rec.id, 'task_id': STALL_42, 'target_task_id': None},
        ]
        assert 'close_only' in result['hint']
        _assert_untouched(queue, rec, level=1)
        assert fired == []

    async def test_a_park_hint_offers_only_rulings_the_server_accepts(self, queue, server, fired):
        rec = _stall(queue, '42', target=False)

        result = await _rule(server, rec, 'park')

        assert result.get('code') == 'park_on_sentinel_subject', result
        assert 'task None' not in result['error']
        assert 'deferred' not in result['hint']
        assert "'restart'" not in result['hint']
        assert "'abandon'" not in result['hint']
        assert 'close_only' in result['hint']
        _assert_untouched(queue, rec, level=1)
        assert fired == []

    @pytest.mark.parametrize('action', ['close_only', 'resume'])
    async def test_a_non_teardown_ruling_is_not_refused(self, queue, server, fired, action):
        rec = _stall(queue, '42', target=False)

        result = await _rule(server, rec, action)

        assert 'code' not in result, result
        assert result['resolution_action'] == action


class TestATargetedStallRecord:
    async def test_a_park_is_refused_naming_the_task_to_defer(self, queue, server, fired):
        rec = _stall(queue, '42', target=True)

        result = await _rule(server, rec, 'park')

        assert result.get('code') == 'park_on_sentinel_subject', result
        assert rec.id in result['error']
        assert 'task 42' in result['error']
        assert "id='42'" in result['hint']
        assert 'deferred' in result['hint']
        assert result['records'] == [
            {'escalation_id': rec.id, 'task_id': STALL_42, 'target_task_id': '42'},
        ]
        _assert_untouched(queue, rec, level=1)
        assert fired == []

    async def test_a_restart_is_applied(self, queue, server, fired):
        rec = _stall(queue, '42', target=True)

        result = await _rule(server, rec, 'restart')

        assert 'code' not in result, result
        assert result['status'] == 'resolved'
        assert result['resolution_action'] == 'restart'
        assert [e.record.id for e in fired] == [rec.id]

    async def test_an_abandon_probes_the_real_task(self, queue, fired):
        probed: list[tuple[str, ...]] = []

        def probe(task_ids: Sequence[str], dispositions: AbandonDispositions) -> Clear:
            probed.append(tuple(task_ids))
            return Clear()

        server = create_server(queue, harness=types.SimpleNamespace(cancel_children_blocker=probe))
        rec = _stall(queue, '42', target=True)

        result = await _rule(server, rec, 'abandon')

        assert 'code' not in result, result
        assert probed == [('42',)]

    async def test_an_abandon_with_children_reads_them_as_the_real_tasks(self, queue, fired):
        probed: list[AbandonDispositions] = []

        def probe(task_ids: Sequence[str], dispositions: AbandonDispositions) -> Clear:
            probed.append(dispositions)
            return Clear()

        server = create_server(queue, harness=types.SimpleNamespace(cancel_children_blocker=probe))
        rec = _stall(queue, '42', target=True)

        result = await call_resolve_issue(
            server, escalation_id=rec.id, resolution='abandon it', action='abandon',
            resolution_class='actionable', children={'12': {'action': 'keep'}},
        )

        assert 'code' not in result, result
        assert [d.carries_dispositions for d in probed] == [True]

    async def test_children_keyed_under_the_real_task_are_refused_as_its_own_key(self, queue, fired):
        # The parse reads the head as task 42, so a child keyed '42' is the head itself.
        server = create_server(queue)
        rec = _stall(queue, '42', target=True)

        result = await call_resolve_issue(
            server, escalation_id=rec.id, resolution='abandon it', action='abandon',
            resolution_class='actionable', children={'42': {'action': 'keep'}},
        )

        assert result.get('error') == 'cancel_children_invalid', result
        assert result['task_id'] == '42'
        _assert_untouched(queue, rec, level=1)

    async def test_an_escalate_model_restart_bumps_the_real_task(self, queue, fired):
        bumped: list[str] = []
        server = create_server(
            queue, harness=types.SimpleNamespace(pre_increment_routing_tier=bumped.append),
        )
        rec = _stall(queue, '42', target=True)

        result = await call_resolve_issue(
            server, escalation_id=rec.id, resolution='restart it', action='restart',
            resolution_class='actionable', escalate_model=True,
        )

        assert 'code' not in result, result
        assert bumped == ['42']


class TestAnL2OverStallRecords:
    async def test_a_restart_over_targeted_members_is_applied_to_head_and_members(
        self, queue, server, fired,
    ):
        m42 = _stall(queue, '42', target=True)
        m43 = _stall(queue, '43', target=True)
        head = seed_escalation(
            queue, level=2, task_id=STALL_42, agent_role='orchestrator-progress-age',
            category='workflow_progress_stalled', members=[m42.id, m43.id],
        )

        result = await _rule(server, head, 'restart')

        assert 'code' not in result, result
        assert {e.record.id for e in fired} == {head.id, m42.id, m43.id}

    async def test_an_escalate_model_restart_bumps_each_member_task(self, queue, fired):
        bumped: list[str] = []
        server = create_server(
            queue, harness=types.SimpleNamespace(pre_increment_routing_tier=bumped.append),
        )
        m42 = _stall(queue, '42', target=True)
        m43 = _stall(queue, '43', target=True)
        head = seed_escalation(
            queue, level=2, task_id=STALL_42, agent_role='orchestrator-progress-age',
            category='workflow_progress_stalled', members=[m42.id, m43.id],
        )

        result = await call_resolve_issue(
            server, escalation_id=head.id, resolution='restart it', action='restart',
            resolution_class='actionable', escalate_model=True,
        )

        assert 'code' not in result, result
        assert bumped == ['42', '43']

    async def test_an_escalate_model_restart_on_a_real_task_l2_bumps_every_member_task(
        self, queue, fired,
    ):
        bumped: list[str] = []
        server = create_server(
            queue, harness=types.SimpleNamespace(pre_increment_routing_tier=bumped.append),
        )
        m5787 = seed_escalation(queue, level=1, task_id='5787')
        m42 = _stall(queue, '42', target=True)
        head = seed_escalation(queue, level=2, task_id='5787', members=[m5787.id, m42.id])

        result = await call_resolve_issue(
            server, escalation_id=head.id, resolution='restart it', action='restart',
            resolution_class='actionable', escalate_model=True,
        )

        assert 'code' not in result, result
        assert bumped == ['5787', '42']
        assert {e.record.id for e in fired} == {head.id, m5787.id, m42.id}

    async def test_an_untargeted_member_refuses_the_restart_and_is_the_one_named(
        self, queue, server, fired,
    ):
        legacy = _stall(queue, '42', target=False)
        task_member = seed_escalation(queue, level=1, task_id='5787')
        head = seed_escalation(
            queue, level=2, task_id=STALL_42, agent_role='orchestrator-progress-age',
            category='workflow_progress_stalled', members=[legacy.id, task_member.id],
        )

        result = await _rule(server, head, 'restart')

        assert result.get('code') == 'ruling_names_no_task', result
        assert result['records'] == [
            {'escalation_id': legacy.id, 'task_id': STALL_42, 'target_task_id': None},
        ]
        assert task_member.id not in result['error']
        _assert_untouched(queue, head, level=2)
        _assert_untouched(queue, legacy, level=1)
        _assert_untouched(queue, task_member, level=1)
        assert fired == []
