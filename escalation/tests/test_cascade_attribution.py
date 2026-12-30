"""An L2 cascade names each member's parent in the record field; ``resolved_by`` is attribution only.

The queue's resolve and park cascades persist ``Escalation.cascade_parent_id``
on each member. A resolve cascade closes each member with the L2's own
resolver; a park leaves a held member's ``resolved_by`` unset. The resolve
callback receives one ``ResolutionEvent`` per record, built in the queue
where the parent is in hand (S2 PRD C3, boundary row 10). Driven through the
queue's public ``resolve``, ``park`` and ``submit_resolved``; observed through
the callback and a fresh queue on disk.
"""

from __future__ import annotations

import json
from pathlib import Path

import pytest
from _escalation_seed import seed_escalation

from escalation.authority import COORDINATOR_IDENTITY
from escalation.models import Escalation, ResolutionEvent, ResolveAction
from escalation.queue import EscalationQueue
from escalation.scan import iter_all_escalation_paths


@pytest.fixture
def queue(tmp_path: Path) -> EscalationQueue:
    return EscalationQueue(tmp_path / 'esc')


@pytest.fixture
def fired(queue: EscalationQueue) -> list[ResolutionEvent]:
    calls: list[ResolutionEvent] = []
    queue.set_resolve_callback(calls.append)
    return calls


def _cluster(queue: EscalationQueue) -> tuple[Escalation, Escalation]:
    member = seed_escalation(queue, level=1, task_id='43')
    l2 = seed_escalation(queue, level=2, task_id='42', members=[member.id])
    return l2, member


def _two_member_cluster(queue: EscalationQueue) -> tuple[Escalation, list[Escalation]]:
    members = [seed_escalation(queue, level=1, task_id=task_id) for task_id in ('44', '45')]
    l2 = seed_escalation(queue, level=2, task_id='42', members=[m.id for m in members])
    return l2, members


def _raw_record(queue: EscalationQueue, esc_id: str) -> dict:
    [path] = [p for p in iter_all_escalation_paths(queue.queue_dir) if p.stem == esc_id]
    return json.loads(path.read_text())


def _stored(queue: EscalationQueue, esc_id: str) -> Escalation:
    stored = EscalationQueue(queue.queue_dir).get(esc_id)
    assert stored is not None
    return stored


def _ruled_restart(queue: EscalationQueue, l2: Escalation) -> None:
    queue.resolve(
        l2.id, 'cluster ruled', resolved_by=COORDINATOR_IDENTITY,
        resolution_class='actionable', resolution_action='restart', recut=True,
    )


class TestAResolveCascade:
    def test_each_member_carries_the_l2s_resolver_and_names_it_parent(self, queue, fired):
        l2, members = _two_member_cluster(queue)

        _ruled_restart(queue, l2)

        for member in members:
            stored = _stored(queue, member.id)
            assert stored.status == 'resolved'
            assert stored.resolved_by == COORDINATOR_IDENTITY
            assert stored.cascade_parent_id == l2.id
        assert _stored(queue, l2.id).cascade_parent_id is None

    def test_no_record_on_disk_names_a_cascade_in_its_resolver(self, queue, fired):
        l2, _members = _two_member_cluster(queue)

        _ruled_restart(queue, l2)

        resolvers = [
            json.loads(path.read_text()).get('resolved_by')
            for path in iter_all_escalation_paths(queue.queue_dir)
        ]
        assert len(resolvers) == 3
        assert not any(isinstance(r, str) and r.startswith('l2-cascade:') for r in resolvers)

    def test_one_event_per_record_each_member_ruled_by_the_l2(self, queue, fired):
        l2, members = _two_member_cluster(queue)

        _ruled_restart(queue, l2)

        stored_l2 = _stored(queue, l2.id)
        assert [e.record.id for e in fired] == [l2.id, *(m.id for m in members)]
        assert all(e.kind == 'resolved' for e in fired)
        l2_event = fired[0]
        assert l2_event.effective_action is ResolveAction.RESTART
        for event in fired[1:]:
            assert event.effective_action is l2_event.effective_action
            assert event.action_stated is True
            assert event.recut is True
            assert event.ruling_record_id == l2.id
            assert event.ruling_resolved_at == stored_l2.resolved_at
            assert event.record.cascade_parent_id == l2.id
            assert event.record.resolved_by == COORDINATOR_IDENTITY

    def test_mutating_a_received_record_changes_nothing_in_the_queue(self, queue, fired):
        l2, members = _two_member_cluster(queue)
        _ruled_restart(queue, l2)

        for event in fired:
            event.record.members.append('esc-99-9')
            event.record.resolution = 'rewritten by a consumer'

        assert queue.get(l2.id).members == [m.id for m in members]
        assert all(queue.get(e.record.id).resolution == 'cluster ruled' for e in fired)


class TestAParkCascade:
    def test_parked_events_for_the_l2_and_each_held_member(self, queue, fired):
        l2, members = _two_member_cluster(queue)

        queue.park(l2.id, 'held for a human', resolved_by=COORDINATOR_IDENTITY)

        assert [e.record.id for e in fired] == [l2.id, *(m.id for m in members)]
        assert all(e.kind == 'parked' for e in fired)
        assert all(e.effective_action is ResolveAction.PARK for e in fired)
        for event in fired[1:]:
            assert event.ruling_record_id == l2.id
            assert event.ruling_resolved_at is None
            assert event.record.resolved_by is None

    def test_a_held_member_keeps_no_resolver_and_names_its_parent(self, queue, fired):
        l2, members = _two_member_cluster(queue)

        queue.park(l2.id, 'held for a human', resolved_by=COORDINATOR_IDENTITY)

        for member in members:
            stored = _stored(queue, member.id)
            assert stored.status == 'pending'
            assert stored.resolved_by is None
            assert stored.cascade_parent_id == l2.id
            assert _raw_record(queue, member.id)['cascade_parent_id'] == l2.id

    def test_a_second_park_keeps_the_parent_a_member_already_names(self, queue, fired):
        member = seed_escalation(queue, level=1, task_id='43')
        first = seed_escalation(queue, level=2, task_id='42', members=[member.id])
        second = seed_escalation(queue, level=2, task_id='46', members=[member.id])

        queue.park(first.id, 'held for a human', resolved_by='interactive')
        queue.park(second.id, 'held again', resolved_by='interactive')

        assert _stored(queue, member.id).cascade_parent_id == first.id

    def test_a_direct_close_clears_a_parent_a_park_left(self, queue, fired):
        l2, member = _cluster(queue)
        queue.park(l2.id, 'held for a human', resolved_by='interactive')

        queue.resolve(member.id, 'fixed directly', resolved_by='interactive')

        stored = _stored(queue, member.id)
        assert stored.status == 'resolved'
        assert stored.cascade_parent_id is None
        assert fired[-1].record.id == member.id
        assert fired[-1].ruling_record_id == member.id

    def test_a_park_delivers_and_holds_only_the_pending_member(self, queue, fired, caplog):
        pending = seed_escalation(queue, level=1, task_id='44')
        closed = seed_escalation(queue, level=1, task_id='45')
        queue.resolve(closed.id, 'fixed directly', resolved_by='interactive')
        unparseable_id = 'esc-47-1'
        (queue.queue_dir / f'{unparseable_id}.json').write_text('{not json')
        unknown_id = 'esc-48-1'
        l2 = seed_escalation(
            queue, level=2, task_id='42',
            members=[pending.id, closed.id, unparseable_id, unknown_id],
        )
        fired.clear()

        with caplog.at_level('WARNING', logger='escalation.queue'):
            queue.park(l2.id, 'held for a human', resolved_by='interactive')

        assert sorted(e.record.id for e in fired) == sorted([l2.id, pending.id])
        assert _stored(queue, pending.id).cascade_parent_id == l2.id
        assert _stored(queue, closed.id).cascade_parent_id is None
        warned = [r.getMessage() for r in caplog.records if r.levelname == 'WARNING']
        assert any(unparseable_id in m and 'unparseable' in m for m in warned)
        assert any(unknown_id in m and 'not found' in m for m in warned)
        assert not any(closed.id in m for m in warned)


class TestSubmitResolved:
    def test_one_resolved_event_ruled_by_the_record_itself(self, queue, fired):
        record = Escalation(
            id=queue.make_id('50'), task_id='50', agent_role='implementer',
            severity='blocking', category='scope_violation', summary='closed as filed',
        )

        queue.submit_resolved(record, 'nothing to do', resolved_by='interactive')

        [event] = fired
        assert event.kind == 'resolved'
        assert event.record.id == record.id
        assert event.ruling_record_id == record.id
        assert event.effective_action is ResolveAction.RESUME
        assert event.action_stated is False
