"""``replan=True`` qualifies a restart resolution: plan fresh, keep the branch (task 7708).

The flag is legal only with ``action='restart'``. Both chokepoints enforce
that pairing: the ``resolve_issue`` tool refuses with code
``replan_requires_restart`` before any read or gate, and
``EscalationQueue.resolve`` raises ``ValueError`` before its lock. Either way
nothing is persisted. On the applied path the queue stamps ``replan`` inside
its lock, beside ``recut``, so the archived record and the resolve-callback
event's record both carry it.

Driven through the public tool surface (``tool.fn``) and the queue's public
``resolve``; observed through ``queue.get`` and the resolve callback.
"""

from __future__ import annotations

import json
from pathlib import Path

import pytest
from _escalation_seed import seed_escalation
from _resolve_issue_call import call_resolve_issue

from escalation.models import Escalation, ResolutionEvent
from escalation.queue import EscalationQueue
from escalation.server import create_server

NON_RESTART_ACTIONS = ['resume', 'park', 'abandon', 'close_only']


def _seed(queue: EscalationQueue, *, level: int = 0, task_id: str = '7708') -> Escalation:
    return seed_escalation(
        queue, level=level, task_id=task_id,
        summary=f'replan test escalation (level={level})',
    )


@pytest.fixture
def queue(tmp_path: Path) -> EscalationQueue:
    return EscalationQueue(tmp_path / 'esc')


@pytest.fixture
def server(queue: EscalationQueue):
    return create_server(queue, startup_sweep=False)


@pytest.fixture
def fired(queue: EscalationQueue) -> list[ResolutionEvent]:
    calls: list[ResolutionEvent] = []
    queue.set_resolve_callback(calls.append)
    return calls


def _stored(queue: EscalationQueue, esc_id: str) -> Escalation:
    stored = queue.get(esc_id)
    assert stored is not None
    return stored


@pytest.mark.asyncio
class TestResolveIssueReplan:
    async def test_restart_with_replan_stamps_the_record_and_the_event(
        self, queue, server, fired,
    ):
        rec = _seed(queue)

        result = await call_resolve_issue(
            server, escalation_id=rec.id, resolution='r', action='restart', replan=True,
        )

        assert 'error' not in result, result
        stored = _stored(queue, rec.id)
        assert stored.status == 'resolved'
        assert stored.resolution_action == 'restart'
        assert stored.replan is True
        assert stored.recut is False
        assert [(e.record.id, e.record.replan) for e in fired] == [(rec.id, True)], (
            'the orchestrator reads replan off the resolved record'
        )

    async def test_plain_restart_does_not_replan(self, queue, server, fired):
        rec = _seed(queue)

        result = await call_resolve_issue(
            server, escalation_id=rec.id, resolution='r', action='restart',
        )

        assert 'error' not in result, result
        assert _stored(queue, rec.id).replan is False
        assert [e.record.replan for e in fired] == [False]

    @pytest.mark.parametrize('action', NON_RESTART_ACTIONS)
    async def test_replan_with_any_other_action_is_refused_and_persists_nothing(
        self, queue, server, fired, action: str,
    ):
        rec = _seed(queue, level=2 if action == 'park' else 0)

        result = await call_resolve_issue(
            server, escalation_id=rec.id, resolution='r', action=action, replan=True,
        )

        assert result.get('code') == 'replan_requires_restart', result
        assert action in result['error']
        assert 'restart' in result['error']
        stored = _stored(queue, rec.id)
        assert stored.status == 'pending'
        assert stored.resolution_action is None
        assert stored.replan is False
        assert stored.to_dict() == rec.to_dict()
        assert fired == []

    async def test_recut_and_replan_together_stamp_both(self, queue, server, fired):
        rec = _seed(queue)

        result = await call_resolve_issue(
            server, escalation_id=rec.id, resolution='r', action='restart',
            recut=True, replan=True,
        )

        assert 'error' not in result, result
        stored = _stored(queue, rec.id)
        assert (stored.recut, stored.replan) == (True, True)
        assert [(e.record.recut, e.record.replan) for e in fired] == [(True, True)]


class TestLegacyRecord:
    def test_a_record_written_without_replan_reads_back_false(self):
        data = Escalation(
            id='esc-7708-1', task_id='7708', agent_role='implementer',
            severity='blocking', category='scope_violation', summary='legacy',
        ).to_dict()
        data.pop('replan', None)

        assert Escalation.from_json(json.dumps(data)).replan is False


class TestQueueResolveReplan:
    def test_restart_with_replan_stamps_archive_and_callback(self, queue, fired):
        rec = _seed(queue)

        esc = queue.resolve(rec.id, 'r', resolution_action='restart', replan=True)

        assert esc is not None and esc.replan is True
        assert _stored(queue, rec.id).replan is True
        assert [(e.record.id, e.record.replan) for e in fired] == [(rec.id, True)]

    def test_replan_with_a_non_restart_action_raises_before_anything_persists(
        self, queue, fired,
    ):
        rec = _seed(queue)

        with pytest.raises(ValueError, match='restart'):
            queue.resolve(rec.id, 'r', resolution_action='resume', replan=True)

        stored = _stored(queue, rec.id)
        assert stored.status == 'pending'
        assert stored.replan is False
        assert (queue.queue_dir / f'{rec.id}.json').exists()
        assert fired == []

    def test_plain_resolve_leaves_replan_false(self, queue, fired):
        rec = _seed(queue)

        esc = queue.resolve(rec.id, 'r', resolution_action='resume')

        assert esc is not None and esc.replan is False
        assert _stored(queue, rec.id).replan is False
