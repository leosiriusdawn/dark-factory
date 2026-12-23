"""``duplicate_of``: a dismissed record names the survivor it duplicates (S2 PRD C5).

The structural rule (a dismissing close only, never the record itself) has one home,
``escalation/src/escalation/models.py::duplicate_of_conflict``. ``EscalationQueue.resolve``
enforces it, and checks the survivor exists in either tier, before the lock. The stamp
lands on the applied path only and is never inherited by cascade members.

Driven against a real ``EscalationQueue``; observed through ``queue.get``, the archived
JSON and the resolve callback.
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pytest
from _escalation_seed import seed_escalation

from escalation.models import Escalation, ResolutionEvent, duplicate_of_conflict
from escalation.queue import EscalationQueue


@pytest.fixture
def queue(tmp_path: Path) -> EscalationQueue:
    return EscalationQueue(tmp_path / 'esc')


@pytest.fixture
def fired(queue: EscalationQueue) -> list[ResolutionEvent]:
    calls: list[ResolutionEvent] = []
    queue.set_resolve_callback(calls.append)
    return calls


def _seed(queue: EscalationQueue, task_id: str, *, level: int = 1, **kw: Any) -> Escalation:
    return seed_escalation(
        queue, level=level, task_id=task_id, summary='duplicate_of test escalation', **kw,
    )


def _stored(queue: EscalationQueue, escalation_id: str) -> Escalation:
    stored = queue.get(escalation_id)
    assert stored is not None, f'{escalation_id} is in neither tier'
    return stored


def _archived_json(queue: EscalationQueue, escalation_id: str) -> dict[str, Any]:
    (path,) = (queue.queue_dir / 'archive').rglob(f'{escalation_id}.json')
    return json.loads(path.read_text())


class TestTheModelField:
    def test_it_defaults_to_none(self) -> None:
        rec = Escalation(id='esc-1-1', task_id='1', agent_role='implementer', summary='s')
        assert rec.duplicate_of is None

    def test_it_round_trips_through_json(self) -> None:
        rec = Escalation(
            id='esc-1-2', task_id='1', agent_role='implementer', summary='s',
            duplicate_of='esc-1-1',
        )
        assert Escalation.from_json(rec.to_json()).duplicate_of == 'esc-1-1'

    def test_a_legacy_record_without_the_key_loads_with_none(self) -> None:
        legacy = Escalation(id='esc-1-3', task_id='1', agent_role='implementer', summary='s').to_dict()
        del legacy['duplicate_of']
        assert Escalation.from_dict(legacy).duplicate_of is None


class TestTheConflictRule:
    @pytest.mark.parametrize('dismiss', [True, False])
    def test_no_duplicate_of_is_never_a_conflict(self, dismiss: bool) -> None:
        assert duplicate_of_conflict('esc-1-2', None, dismiss=dismiss) is None

    def test_a_dismissing_close_naming_another_record_is_legal(self) -> None:
        assert duplicate_of_conflict('esc-1-2', 'esc-1-1', dismiss=True) is None

    def test_a_non_dismissing_close_is_a_conflict(self) -> None:
        conflict = duplicate_of_conflict('esc-1-2', 'esc-1-1', dismiss=False)
        assert conflict is not None
        assert 'esc-1-2' in conflict
        assert 'esc-1-1' in conflict
        assert 'dismiss' in conflict

    def test_naming_the_record_itself_is_a_conflict(self) -> None:
        conflict = duplicate_of_conflict('esc-1-2', 'esc-1-2', dismiss=True)
        assert conflict is not None
        assert 'esc-1-2' in conflict


class TestTheQueueStamp:
    def test_a_dismissal_naming_a_pending_survivor_stamps_it(self, queue) -> None:
        survivor = _seed(queue, '9758-a')
        rec = _seed(queue, '9758-b')

        queue.resolve(rec.id, 'dup', dismiss=True, duplicate_of=survivor.id)

        assert _stored(queue, rec.id).duplicate_of == survivor.id
        assert _archived_json(queue, rec.id)['duplicate_of'] == survivor.id
        assert _stored(queue, survivor.id).status == 'pending'

    def test_a_dismissal_naming_an_archived_survivor_stamps_it(self, queue) -> None:
        survivor = _seed(queue, '9758-c')
        rec = _seed(queue, '9758-d')
        queue.resolve(survivor.id, 'fixed', resolution_action='resume')

        queue.resolve(rec.id, 'dup', dismiss=True, duplicate_of=survivor.id)

        assert _stored(queue, rec.id).duplicate_of == survivor.id
        assert _archived_json(queue, rec.id)['duplicate_of'] == survivor.id


class TestTheQueueRefusal:
    def _assert_untouched(self, queue: EscalationQueue, rec: Escalation, fired: list) -> None:
        assert (queue.queue_dir / f'{rec.id}.json').exists()
        stored = _stored(queue, rec.id)
        assert stored.status == 'pending'
        assert stored.duplicate_of is None
        assert fired == []

    def test_a_non_dismissing_close_raises(self, queue, fired) -> None:
        survivor = _seed(queue, '9758-e')
        rec = _seed(queue, '9758-f')

        with pytest.raises(ValueError, match=rec.id):
            queue.resolve(rec.id, 'dup', dismiss=False, duplicate_of=survivor.id)

        self._assert_untouched(queue, rec, fired)

    def test_naming_the_record_itself_raises(self, queue, fired) -> None:
        rec = _seed(queue, '9758-g')

        with pytest.raises(ValueError, match=rec.id):
            queue.resolve(rec.id, 'dup', dismiss=True, duplicate_of=rec.id)

        self._assert_untouched(queue, rec, fired)

    def test_naming_a_record_in_neither_tier_raises(self, queue, fired) -> None:
        rec = _seed(queue, '9758-h')

        with pytest.raises(ValueError, match='esc-nowhere-1'):
            queue.resolve(rec.id, 'dup', dismiss=True, duplicate_of='esc-nowhere-1')

        self._assert_untouched(queue, rec, fired)


class TestTheCascade:
    def test_members_do_not_inherit_the_stamp(self, queue) -> None:
        survivor = _seed(queue, '9758-i')
        first = _seed(queue, '9758-j')
        second = _seed(queue, '9758-k')
        l2 = _seed(queue, '9758-l', level=2, members=[first.id, second.id])

        queue.resolve(
            l2.id, 'dup cluster', dismiss=True, resolution_class='benign', duplicate_of=survivor.id,
        )

        assert _stored(queue, l2.id).duplicate_of == survivor.id
        for member in (first, second):
            stored = _stored(queue, member.id)
            assert stored.status == 'dismissed'
            assert stored.duplicate_of is None
            assert stored.cascade_parent_id == l2.id


class TestTheAlreadyTerminalPath:
    def test_a_second_dismissal_does_not_move_the_stamp(self, queue) -> None:
        first_survivor = _seed(queue, '9758-m')
        second_survivor = _seed(queue, '9758-n')
        rec = _seed(queue, '9758-o')
        queue.resolve(rec.id, 'dup', dismiss=True, duplicate_of=first_survivor.id)

        queue.resolve(rec.id, 'dup again', dismiss=True, duplicate_of=second_survivor.id)

        assert _stored(queue, rec.id).duplicate_of == first_survivor.id
