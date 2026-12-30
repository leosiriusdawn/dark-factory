"""The /api/v2/dashboard/escalations wire encoder: dashboard.data.escalations_wire::compact_escalations.

The blocks are hand-built in the shape ``redux_api.shape_escalations`` returns.
"""

from __future__ import annotations

import copy
import json
from typing import Any

import pytest
from _escalations_wire_read import expand_escalations, held_escalations

from dashboard.data.escalations_wire import compact_escalations

_ENVELOPE_KEYS = {'as_of', 'state', 'reason', 'freshness_bound_seconds'}

_SKIPPED = [{'path': 'esc-bad.json', 'error': 'Expecting value'}]


def _card(task_id: int) -> dict[str, Any]:
    return {'id': task_id, 'title': f'task {task_id}', 'status': 'pending'}


def _fresh(value: Any, as_of: str = '2026-12-30T16:46:00+00:00') -> dict[str, Any]:
    return {
        'value': value, 'as_of': as_of, 'state': 'fresh', 'reason': None, 'freshness_bound_seconds': 45,
    }


def _stale(value: Any) -> dict[str, Any]:
    return {**_fresh(value, '2026-12-30T16:40:00+00:00'), 'state': 'stale', 'reason': 'older than its bound'}


def _unknown(reason: str = 'no task id') -> dict[str, Any]:
    return {
        'value': None, 'as_of': None, 'state': 'unknown', 'reason': reason, 'freshness_bound_seconds': 1200,
    }


def _row(n: int, **overrides: Any) -> dict[str, Any]:
    """Escalation *n*, a pending row whose id, task_id, summary and timestamp are its own, then *overrides*."""
    return {
        'id': f'esc-{n}-1',
        'task_id': str(n),
        'level': 2,
        'status': 'pending',
        'severity': 'blocking',
        'summary': f'summary {n}',
        'timestamp': f'2026-12-30T10:00:{n:02d}+00:00',
        'category': 'design_concern',
        'agent_role': 'implementer',
        'worktree': None,
        'workflow_state': None,
        'suggested_action': f'act on {n}',
        'resolution': None,
        'delivered_check_owner': None,
        'dedupe_count': 0,
        'project': 'alpha',
        'task': _fresh(_card(n)),
        **overrides,
    }


def _views(count: int) -> dict[str, Any]:
    return {'queue_pending': _fresh(count), 'open_in_history': _fresh(count + 1)}


def _summary(count: int) -> dict[str, Any]:
    return {
        'by_level': {'0': 0, '1': 0, '2': count},
        'by_status': {'pending': count, 'resolved': 0, 'dismissed': 0},
        'skipped_count': 0,
    }


def _queue(label: str, rows: list[dict[str, Any]]) -> dict[str, Any]:
    return {
        'id': f'/p/{label}', 'label': label, 'kind': 'orchestrator',
        'summary': _summary(len(rows)), 'skipped': copy.deepcopy(_SKIPPED),
        'escalations': rows, 'views': _views(len(rows)),
    }


def _block(*queues: dict[str, Any]) -> dict[str, Any]:
    count = sum(len(queue['escalations']) for queue in queues)
    return {'subsections': list(queues), 'summary': _summary(count), 'views': _views(count)}


def _compact_queue(*rows: dict[str, Any]) -> dict[str, Any]:
    [sub] = compact_escalations(_block(_queue('alpha', list(rows))))['subsections']
    return sub


def _as_json(value: Any) -> str:
    """Text, because Python's ``==`` would let a decoded ``0`` stand in for a source ``False``."""
    return json.dumps(value, sort_keys=True)


def _mixed_block() -> dict[str, Any]:
    """Fresh, stale and unknown cards in one queue; a one-row queue with a check owner; an empty queue."""
    owner = {'task_id': '4', 'check_name': 'c', 'sidecar': {'path': 'p', 'on_main': 'declares'}}
    return _block(
        _queue('alpha', [
            _row(1),
            _row(2, task=_stale(_card(2)), level=0, worktree='/w/2'),
            _row(3, task=_unknown(), status='dismissed', category=None),
            _row(4, task=_unknown(), dedupe_count=False),
            _row(5, task=_unknown('store unreachable'), dedupe_count=3),
        ]),
        _queue('beta', [_row(9, project='beta', delivered_check_owner=owner)]),
        _queue('gamma', []),
    )


class TestRowDefaults:
    def test_a_scalar_two_rows_hold_crosses_once(self):
        sub = _compact_queue(_row(1), _row(2))

        assert sub['row_defaults'] == {
            'level': 2, 'status': 'pending', 'severity': 'blocking', 'category': 'design_concern',
            'agent_role': 'implementer', 'worktree': None, 'workflow_state': None, 'resolution': None,
            'delivered_check_owner': None, 'dedupe_count': 0, 'project': 'alpha', 'envelope_ix': 0,
        }
        assert sub['escalations'] == [
            {
                'id': f'esc-{n}-1', 'task_id': str(n), 'summary': f'summary {n}',
                'timestamp': f'2026-12-30T10:00:0{n}+00:00', 'suggested_action': f'act on {n}',
                'card': _card(n),
            }
            for n in (1, 2)
        ]

    def test_a_row_off_the_default_keeps_its_own_value(self):
        sub = _compact_queue(_row(1), _row(2), _row(3, category=None, level=0, worktree='/w/3'))
        odd = sub['escalations'][2]

        assert (odd['category'], odd['level'], odd['worktree']) == (None, 0, '/w/3')
        assert sub['row_defaults']['category'] == 'design_concern'

    def test_each_queue_has_its_own_defaults(self):
        block = _block(
            _queue('alpha', [_row(1), _row(2)]),
            _queue('beta', [
                _row(n, category='stale_gate', agent_role='recon', project='beta') for n in (3, 4)
            ]),
        )

        alpha, beta = (sub['row_defaults'] for sub in compact_escalations(block)['subsections'])
        keys = ('category', 'agent_role', 'project')
        assert [alpha[key] for key in keys] == ['design_concern', 'implementer', 'alpha']
        assert [beta[key] for key in keys] == ['stale_gate', 'recon', 'beta']

    def test_the_most_common_value_wins(self):
        sub = _compact_queue(
            _row(1, level=1), _row(2, level=1), _row(3), _row(4), _row(5),
        )

        assert sub['row_defaults']['level'] == 2
        assert [row.get('level') for row in sub['escalations']] == [1, 1, None, None, None]

    def test_a_value_one_row_holds_is_not_hoisted(self):
        sub = _compact_queue(_row(1, level=1), _row(2, level=2))

        assert 'level' not in sub['row_defaults']
        assert [row['level'] for row in sub['escalations']] == [1, 2]

    def test_a_one_row_queue_hoists_nothing(self):
        sub = _compact_queue(_row(1))

        assert sub['row_defaults'] == {}
        assert set(sub['escalations'][0]) == (set(_row(1)) - {'task'}) | {'card', 'envelope_ix'}

    def test_every_row_keeps_its_id_even_a_repeated_one(self):
        sub = _compact_queue(_row(1), _row(2, id='esc-1-1'))

        assert [row['id'] for row in sub['escalations']] == ['esc-1-1', 'esc-1-1']
        assert 'id' not in sub['row_defaults']

    def test_a_shared_object_stays_on_its_rows_and_its_nulls_are_hoisted(self):
        owner = {'task_id': '4', 'check_name': 'c', 'sidecar': None}
        card = _card(7)
        sub = _compact_queue(
            _row(1, delivered_check_owner=owner, task=_fresh(card)),
            _row(2, delivered_check_owner=owner, task=_fresh(card)),
            _row(3, delivered_check_owner=owner, task=_unknown()),
            _row(4, task=_unknown()),
            _row(5, task=_unknown()),
        )

        assert sub['row_defaults']['delivered_check_owner'] is None
        assert sub['row_defaults']['card'] is None
        assert [row.get('delivered_check_owner', 'absent') for row in sub['escalations']] == [
            owner, owner, owner, 'absent', 'absent',
        ]
        assert [row.get('card', 'absent') for row in sub['escalations']] == [
            card, card, 'absent', 'absent', 'absent',
        ]

    def test_false_is_not_zero(self):
        sub = _compact_queue(_row(1), _row(2, dedupe_count=False), _row(3))

        assert sub['row_defaults']['dedupe_count'] == 0
        assert [row.get('dedupe_count', 'absent') for row in sub['escalations']] == ['absent', False, 'absent']


class TestCardEnvelopes:
    def test_each_distinct_envelope_crosses_once_in_first_seen_order(self):
        tasks = [_unknown(), _fresh(_card(2)), _unknown(), _stale(_card(4)), _fresh(_card(5))]
        sub = _compact_queue(*(_row(n, task=task) for n, task in enumerate(tasks, start=1)))

        envelopes = sub['card_envelopes']
        assert [envelope['state'] for envelope in envelopes] == ['unknown', 'fresh', 'stale']
        assert all(set(envelope) == _ENVELOPE_KEYS for envelope in envelopes)
        rows = [{**sub['row_defaults'], **row} for row in sub['escalations']]
        assert [row['envelope_ix'] for row in rows] == [0, 1, 0, 2, 1]
        assert [row['card'] for row in rows] == [task['value'] for task in tasks]
        assert not any('task' in row for row in rows)

    def test_each_queue_has_its_own_envelopes(self):
        block = _block(
            _queue('alpha', [_row(1, task=_unknown())]), _queue('beta', [_row(2)]),
        )

        alpha, beta = compact_escalations(block)['subsections']
        assert [envelope['state'] for envelope in alpha['card_envelopes']] == ['unknown']
        assert [envelope['state'] for envelope in beta['card_envelopes']] == ['fresh']


def test_an_empty_queue_carries_empty_tables():
    sub = _compact_queue()

    assert (sub['escalations'], sub['row_defaults'], sub['card_envelopes']) == ([], {}, [])


def test_everything_but_the_rows_crosses_unchanged_and_the_input_is_not_mutated():
    block = _mixed_block()
    before = copy.deepcopy(block)

    wire = compact_escalations(block)

    assert _as_json(block) == _as_json(before)
    assert (wire['summary'], wire['views']) == (before['summary'], before['views'])
    for sub, source in zip(wire['subsections'], before['subsections'], strict=True):
        for key in ('id', 'label', 'kind', 'summary', 'skipped', 'views'):
            assert sub[key] == source[key], (source['label'], key)


class TestRefusals:
    @pytest.mark.parametrize('change, offending', [
        (lambda row: row.pop('resolution'), 'resolution'),
        (lambda row: row.update(surprise=1), 'surprise'),
    ])
    def test_a_row_whose_keys_differ_from_its_queue_s_first_row(self, change, offending):
        odd = _row(2)
        change(odd)

        with pytest.raises(ValueError) as raised:
            _compact_queue(_row(1), odd)

        for part in ('alpha', 'esc-2-1', offending):
            assert part in str(raised.value)

    def test_a_queue_whose_rows_carry_no_task(self):
        bare = _row(1)
        del bare['task']

        with pytest.raises(ValueError) as raised:
            _compact_queue(bare)

        for part in ('alpha', 'esc-1-1', 'task'):
            assert part in str(raised.value)


class TestRoundTrip:
    def test_the_held_block_is_the_source_block(self):
        block = _mixed_block()

        assert _as_json(held_escalations(compact_escalations(block))) == _as_json(block)

    @pytest.mark.large
    def test_the_expanded_block_is_the_source_block(self):
        block = _mixed_block()

        assert _as_json(expand_escalations(compact_escalations(block))) == _as_json(block)
