"""An L2 cascade names each member's parent in the record field AND the attribution.

The queue's resolve and park cascades persist ``Escalation.cascade_parent_id``
on each member, and (until S2 β2) also stamp ``models.cascade_resolved_by`` on
the member's ``resolved_by``; ``models.cascade_parent_id`` is that
attribution's reader. Driven through the queue's public ``resolve`` and
``park``; observed through the resolve callback and a fresh queue on disk.
"""

from __future__ import annotations

import json
from pathlib import Path

import pytest
from _escalation_seed import seed_escalation

from escalation.authority import COORDINATOR_IDENTITY
from escalation.models import Escalation, cascade_parent_id, cascade_resolved_by
from escalation.queue import EscalationQueue
from escalation.scan import iter_all_escalation_paths


@pytest.fixture
def queue(tmp_path: Path) -> EscalationQueue:
    return EscalationQueue(tmp_path / 'esc')


@pytest.fixture
def fired(queue: EscalationQueue) -> list[Escalation]:
    calls: list[Escalation] = []
    queue.set_resolve_callback(calls.append)
    return calls


def _cluster(queue: EscalationQueue) -> tuple[Escalation, Escalation]:
    member = seed_escalation(queue, level=1, task_id='43')
    l2 = seed_escalation(queue, level=2, task_id='42', members=[member.id])
    return l2, member


def _fired_for(fired: list[Escalation], esc_id: str) -> Escalation:
    [esc] = [e for e in fired if e.id == esc_id]
    return esc


class TestCascadeAttributionRoundTrip:
    def test_the_reader_recovers_the_parent_the_writer_named(self):
        assert cascade_parent_id(cascade_resolved_by('esc-42-7')) == 'esc-42-7'

    @pytest.mark.parametrize(
        'resolved_by', [None, 'steward', 'escalation-watcher', 'l2-cascade:', 42],
    )
    def test_anything_else_names_no_parent(self, resolved_by: object):
        assert cascade_parent_id(resolved_by) is None


class TestQueueCascadesStampTheWriter:
    def test_a_resolve_cascade_names_the_parent(self, queue, fired):
        l2, member = _cluster(queue)

        queue.resolve(l2.id, 'fixed upstream', resolved_by='interactive', resolution_class='actionable')

        assert cascade_parent_id(_fired_for(fired, member.id).resolved_by) == l2.id
        assert cascade_parent_id(_fired_for(fired, l2.id).resolved_by) is None

    def test_a_park_cascade_names_the_parent(self, queue, fired):
        l2, member = _cluster(queue)

        queue.park(l2.id, 'held for a human', resolved_by='interactive')

        assert cascade_parent_id(_fired_for(fired, member.id).resolved_by) == l2.id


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


class TestCascadeParentIsPersisted:
    def test_a_resolve_cascade_persists_the_parent_on_each_member(self, queue, fired):
        l2, members = _two_member_cluster(queue)

        queue.resolve(
            l2.id, 'cluster ruled', resolved_by=COORDINATOR_IDENTITY, resolution_class='actionable',
        )

        for member in members:
            stored = _stored(queue, member.id)
            assert stored.status != 'pending'
            assert stored.cascade_parent_id == l2.id
            assert _raw_record(queue, member.id)['cascade_parent_id'] == l2.id
            assert cascade_parent_id(stored.resolved_by) == l2.id
        assert _stored(queue, l2.id).cascade_parent_id is None

    def test_a_park_persists_the_parent_on_each_pending_member(self, queue, fired):
        l2, members = _two_member_cluster(queue)

        queue.park(l2.id, 'held for a human', resolved_by='interactive')

        for member in members:
            stored = _stored(queue, member.id)
            assert stored.status == 'pending'
            assert stored.cascade_parent_id == l2.id
            assert stored.resolved_by is None
            assert cascade_parent_id(_fired_for(fired, member.id).resolved_by) == l2.id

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

        assert sorted(e.id for e in fired) == sorted([l2.id, pending.id])
        assert _stored(queue, pending.id).cascade_parent_id == l2.id
        assert _stored(queue, closed.id).cascade_parent_id is None
        warned = [r.getMessage() for r in caplog.records if r.levelname == 'WARNING']
        assert any(unparseable_id in m and 'unparseable' in m for m in warned)
        assert any(unknown_id in m and 'not found' in m for m in warned)
        assert not any(closed.id in m for m in warned)
