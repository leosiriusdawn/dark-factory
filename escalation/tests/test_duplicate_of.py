"""``duplicate_of``: a dismissed record names the survivor it duplicates (S2 PRD C5).

The structural rule (a dismissing close only, never the record itself) has one home,
``escalation/src/escalation/models.py::duplicate_of_conflict``. ``EscalationQueue.resolve``
enforces it, and checks the survivor exists in either tier, before the lock. The stamp
lands on the applied path only and is never inherited by cascade members.

At the tool, ``resolve_issue(duplicate_of=...)`` is legal on an ARCHIVE_DISMISSED row only
(close_only, abandon); ``ladder_gates.py::duplicate_of_survivor`` refuses anything else with
``invalid_duplicate_of`` and writes nothing.

Driven against a real ``EscalationQueue``, at the queue and through the public tool;
observed through ``queue.get``, the archived JSON and the resolve callback.
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pytest
from _escalation_seed import seed_escalation
from _resolve_issue_call import call_resolve_issue

from escalation.ladder_gates import RESOLVE_GATES, duplicate_of_survivor
from escalation.models import (
    INVALID_DUPLICATE_OF_CODE,
    DuplicateOfRefused,
    Escalation,
    ResolutionEvent,
    duplicate_of_conflict,
    duplicate_of_survivor_conflict,
)
from escalation.queue import EscalationQueue
from escalation.server import create_server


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


def _model(escalation_id: str, **kw: Any) -> Escalation:
    return Escalation(
        id=escalation_id, task_id='1', agent_role='implementer', severity='blocking',
        category='scope_violation', summary='s', **kw,
    )


class TestTheModelField:
    def test_it_defaults_to_none(self) -> None:
        assert _model('esc-1-1').duplicate_of is None

    def test_it_round_trips_through_json(self) -> None:
        rec = _model('esc-1-2', duplicate_of='esc-1-1')
        assert Escalation.from_json(rec.to_json()).duplicate_of == 'esc-1-1'

    def test_a_legacy_record_without_the_key_loads_with_none(self) -> None:
        legacy = _model('esc-1-3').to_dict()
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

    def test_the_message_names_no_queue_keyword(self) -> None:
        conflict = duplicate_of_conflict('esc-1-2', 'esc-1-1', dismiss=False)
        assert conflict is not None
        assert 'dismiss=' not in conflict


class TestTheSurvivorRule:
    """The survivor is judged by the id it carries, not by the string that found it."""

    def test_a_survivor_read_by_its_own_id_is_legal(self) -> None:
        assert duplicate_of_survivor_conflict('esc-1-2', 'esc-1-1', _model('esc-1-1')) is None

    def test_no_survivor_is_a_conflict(self) -> None:
        conflict = duplicate_of_survivor_conflict('esc-1-2', 'esc-nowhere-1', None)
        assert conflict is not None
        assert 'esc-nowhere-1' in conflict

    def test_an_alias_of_another_record_is_a_conflict(self) -> None:
        conflict = duplicate_of_survivor_conflict('esc-1-2', './esc-1-1', _model('esc-1-1'))
        assert conflict is not None
        assert './esc-1-1' in conflict
        assert "'esc-1-1'" in conflict

    def test_an_alias_of_the_record_itself_is_a_conflict(self) -> None:
        conflict = duplicate_of_survivor_conflict('esc-1-2', './esc-1-2', _model('esc-1-2'))
        assert conflict is not None
        assert 'itself' in conflict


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

    def test_a_path_alias_of_the_record_itself_raises(self, queue, fired) -> None:
        rec = _seed(queue, '9758-ha')
        assert _stored(queue, f'./{rec.id}').id == rec.id

        with pytest.raises(ValueError, match='itself'):
            queue.resolve(rec.id, 'dup', dismiss=True, duplicate_of=f'./{rec.id}')

        self._assert_untouched(queue, rec, fired)

    def test_a_path_alias_of_another_record_raises(self, queue, fired) -> None:
        survivor = _seed(queue, '9758-hb')
        rec = _seed(queue, '9758-hc')
        assert _stored(queue, f'./{survivor.id}').id == survivor.id

        with pytest.raises(ValueError, match=survivor.id):
            queue.resolve(rec.id, 'dup', dismiss=True, duplicate_of=f'./{survivor.id}')

        self._assert_untouched(queue, rec, fired)

    @pytest.mark.parametrize('dismiss', [False, True])
    def test_each_refusal_carries_the_wire_code(self, queue, fired, dismiss: bool) -> None:
        rec = _seed(queue, '9758-hd')
        duplicate_of = rec.id if dismiss else 'esc-nowhere-1'

        with pytest.raises(DuplicateOfRefused) as raised:
            queue.resolve(rec.id, 'dup', dismiss=dismiss, duplicate_of=duplicate_of)

        assert raised.value.code == INVALID_DUPLICATE_OF_CODE == 'invalid_duplicate_of'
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


# ---------------------------------------------------------------------------
# The tool: resolve_issue(duplicate_of=...)
# ---------------------------------------------------------------------------


@pytest.fixture
def server(queue: EscalationQueue):
    return create_server(queue, startup_sweep=False)


async def _resolve(server: Any, rec: Escalation, action: str, **kw: Any) -> dict[str, Any]:
    return await call_resolve_issue(
        server, escalation_id=rec.id, resolution=f'{action} it', action=action, **kw,
    )


@pytest.mark.asyncio
@pytest.mark.medium
class TestTheToolStamp:
    async def test_close_only_naming_a_pending_survivor(self, queue, server) -> None:
        survivor = _seed(queue, '9758-p')
        rec = _seed(queue, '9758-q')

        result = await _resolve(server, rec, 'close_only', duplicate_of=survivor.id)

        assert 'code' not in result, result
        assert result['duplicate_of'] == survivor.id
        assert _stored(queue, rec.id).duplicate_of == survivor.id

    async def test_close_only_naming_a_dismissed_survivor(self, queue, server) -> None:
        survivor = _seed(queue, '9758-r')
        rec = _seed(queue, '9758-s')
        queue.resolve(survivor.id, 'gone', dismiss=True, resolution_action='close_only')

        result = await _resolve(server, rec, 'close_only', duplicate_of=survivor.id)

        assert 'code' not in result, result
        assert result['duplicate_of'] == survivor.id
        assert _stored(queue, rec.id).duplicate_of == survivor.id

    async def test_abandon_persists_it(self, queue, server) -> None:
        survivor = _seed(queue, '9758-t')
        rec = _seed(queue, '9758-u')

        result = await _resolve(server, rec, 'abandon', duplicate_of=survivor.id)

        assert 'code' not in result, result
        assert result['task_status_effect'] == 'none_no_orchestrator'
        assert _stored(queue, rec.id).duplicate_of == survivor.id


@pytest.mark.asyncio
@pytest.mark.medium
class TestTheToolRefusal:
    async def _assert_refused(
        self, queue: EscalationQueue, server: Any, fired: list, rec: Escalation, action: str,
        duplicate_of: str,
    ) -> None:
        before = _stored(queue, rec.id).to_dict()

        result = await _resolve(server, rec, action, duplicate_of=duplicate_of)

        assert result.get('code') == 'invalid_duplicate_of', result
        assert result['gate'] == 'duplicate_of_survivor'
        assert _stored(queue, rec.id).to_dict() == before
        assert fired == []

    @pytest.mark.parametrize('action', ['resume', 'restart', 'park'])
    async def test_a_row_that_does_not_dismiss(self, queue, server, fired, action) -> None:
        survivor = _seed(queue, '9758-v')
        rec = _seed(queue, '9758-w')
        await self._assert_refused(queue, server, fired, rec, action, survivor.id)

    async def test_an_id_in_neither_tier(self, queue, server, fired) -> None:
        rec = _seed(queue, '9758-x')
        await self._assert_refused(queue, server, fired, rec, 'close_only', 'esc-nowhere-1')

    async def test_the_record_itself(self, queue, server, fired) -> None:
        rec = _seed(queue, '9758-y')
        await self._assert_refused(queue, server, fired, rec, 'close_only', rec.id)

    async def test_a_path_alias_of_the_record_itself(self, queue, server, fired) -> None:
        rec = _seed(queue, '9758-ya')
        await self._assert_refused(queue, server, fired, rec, 'close_only', f'./{rec.id}')

    async def test_a_path_alias_of_another_record(self, queue, server, fired) -> None:
        survivor = _seed(queue, '9758-yb')
        rec = _seed(queue, '9758-yc')
        await self._assert_refused(queue, server, fired, rec, 'abandon', f'./{survivor.id}')

    async def test_a_non_dismissing_row_is_told_which_actions_may_name_one(
        self, queue, server,
    ) -> None:
        survivor = _seed(queue, '9758-yd')
        rec = _seed(queue, '9758-ye')

        result = await _resolve(server, rec, 'resume', duplicate_of=survivor.id)

        assert result.get('code') == 'invalid_duplicate_of', result
        assert 'dismiss=' not in result['error']
        assert 'abandon or close_only' in result['error']


@pytest.mark.asyncio
@pytest.mark.medium
class TestTheStoreRefusalThroughTheTool:
    """A survivor the gate saw but the write did not (a prune between them) answers the wire code."""

    async def test_the_stores_refusal_answers_invalid_duplicate_of(self, queue, fired) -> None:
        gates_without_the_survivor_check = tuple(
            gate for gate in RESOLVE_GATES if gate is not duplicate_of_survivor
        )
        server = create_server(
            queue, startup_sweep=False, resolve_gates=gates_without_the_survivor_check,
        )
        rec = _seed(queue, '9758-yf')
        before = _stored(queue, rec.id).to_dict()

        result = await _resolve(server, rec, 'close_only', duplicate_of='esc-nowhere-1')

        assert result.get('code') == 'invalid_duplicate_of', result
        assert 'esc-nowhere-1' in result['error']
        assert _stored(queue, rec.id).to_dict() == before
        assert fired == []


@pytest.mark.asyncio
@pytest.mark.medium
class TestTheToolCascade:
    async def test_members_do_not_inherit_it(self, queue, server) -> None:
        survivor = _seed(queue, '9758-z')
        first = _seed(queue, '9758-za')
        second = _seed(queue, '9758-zb')
        l2 = _seed(queue, '9758-zc', level=2, members=[first.id, second.id])

        result = await _resolve(
            server, l2, 'close_only', duplicate_of=survivor.id, resolution_class='benign',
        )

        assert 'code' not in result, result
        assert _stored(queue, l2.id).duplicate_of == survivor.id
        for member in (first, second):
            stored = _stored(queue, member.id)
            assert stored.status == 'dismissed'
            assert stored.duplicate_of is None
