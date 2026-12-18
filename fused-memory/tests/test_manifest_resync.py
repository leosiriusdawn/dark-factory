"""Tests for fused_memory.server.manifest_resync — the capability-manifest re-sync.

decide_resync is the pure three-way rule (base = metadata.delivered_checks_stamp,
ours = metadata.delivered_checks, theirs = the sidecar at main), tested as one
table, one row per case (task 5489).
"""

from __future__ import annotations

import dataclasses

import pytest
from shared.capability_manifest import DeliveredCheckMeta, DeliveredChecksStamp, checks_digest

from fused_memory.server.manifest_resync import ResyncDecision, ResyncKind, decide_resync

pytestmark = [pytest.mark.medium]

SIDECAR = 'plans/x-prd.capability-manifest.yaml'
LABEL = 'alpha'

A = {'name': 'cap-a', 'kind': 'grep', 'pattern': 'FutureA', 'expect': 'present'}
B = {'name': 'cap-b', 'kind': 'grep', 'pattern': 'FutureB', 'expect': 'present'}
B2 = {**B, 'pattern': 'FutureB2'}
C = {'name': 'cap-c', 'kind': 'path', 'expect': 'present', 'paths': ['src/c.py']}


def _full(entry):
    return DeliveredCheckMeta.model_validate(entry).model_dump()


def _stamp(sidecar_entries, copied_entries=None, *, sidecar=SIDECAR, label=LABEL):
    return DeliveredChecksStamp(
        sidecar=sidecar,
        label=label,
        sidecar_digest=checks_digest(sidecar_entries),
        copied_digest=checks_digest(sidecar_entries if copied_entries is None else copied_entries),
        main_at_stamp='a' * 40,
    )


_IN_SYNC = {'kind': ResyncKind.IN_SYNC, 'refresh_stamp': False}

# (stamp, sidecar_entries at main, metadata_entries, base_entries, expected attributes).
# Name-list attributes are compared as lists; 'target' as the list of target names.
_TABLE = [
    pytest.param(
        _stamp([A, B]), [A, B], [A, B], [A, B], _IN_SYNC,
        id='1-stamped-nothing-moved-in-sync',
    ),
    pytest.param(
        _stamp([A, B]), [A, B], [A, B2], [A, B],
        {'kind': ResyncKind.METADATA_AHEAD, 'refresh_stamp': False},
        id='2-stamped-metadata-moved-metadata-ahead',
    ),
    pytest.param(
        _stamp([A]), [A, B], [A], [A],
        {'kind': ResyncKind.FAST_FORWARD, 'target': ['cap-a', 'cap-b'], 'to_screen': ['cap-b'],
         'added': ['cap-b'], 'removed': [], 'changed': []},
        id='3-stamped-capability-appended-fast-forward',
    ),
    pytest.param(
        _stamp([A, B, C]), [A, B2], [A, B, C], [A, B, C],
        {'kind': ResyncKind.FAST_FORWARD, 'target': ['cap-a', 'cap-b'], 'to_screen': ['cap-b'],
         'added': [], 'removed': ['cap-c'], 'changed': ['cap-b']},
        id='4-stamped-descriptor-edited-and-one-dropped-fast-forward',
    ),
    pytest.param(
        _stamp([A, B]), [], [A, B], [A, B],
        {'kind': ResyncKind.FAST_FORWARD, 'target': [], 'to_screen': [], 'added': [],
         'removed': ['cap-a', 'cap-b'], 'changed': []},
        id='5-stamped-mechanical-list-emptied-fast-forward',
    ),
    pytest.param(
        _stamp([A]), [A, B], [B, A], [A],
        {'kind': ResyncKind.IN_SYNC, 'refresh_stamp': True, 'to_screen': []},
        id='6-stamped-both-moved-and-agree-in-sync-refresh',
    ),
    pytest.param(
        _stamp([A]), [A, B], [A, C], [A],
        {'kind': ResyncKind.DIVERGED, 'refresh_stamp': False},
        id='7-stamped-both-moved-and-differ-diverged',
    ),
    pytest.param(None, [A, B], [B, A], None, _IN_SYNC, id='8-legacy-equal-in-sync-no-write'),
    pytest.param(
        None, [A, B, C], [A], None,
        {'kind': ResyncKind.FAST_FORWARD, 'target': ['cap-a', 'cap-b', 'cap-c'],
         'to_screen': ['cap-b', 'cap-c'], 'added': ['cap-b', 'cap-c'], 'removed': [], 'changed': []},
        id='9-legacy-metadata-contained-additive-fast-forward',
    ),
    pytest.param(
        None, [A, B], [], None,
        {'kind': ResyncKind.FAST_FORWARD, 'target': ['cap-a', 'cap-b'],
         'to_screen': ['cap-a', 'cap-b'], 'added': ['cap-a', 'cap-b']},
        id='9b-legacy-wiped-metadata-additive-fast-forward',
    ),
    pytest.param(
        None, [A], [A, B], None, {'kind': ResyncKind.DIVERGED},
        id='10-legacy-metadata-names-a-capability-the-sidecar-lacks-diverged',
    ),
    pytest.param(
        None, [A, B], [A, B2], None, {'kind': ResyncKind.DIVERGED},
        id='11-legacy-shared-descriptor-differs-diverged',
    ),
    pytest.param(
        _stamp([A, B], label='beta'), [A], [A, B], [A, B], {'kind': ResyncKind.DIVERGED},
        id='12-stamp-for-another-label-is-disregarded',
    ),
    pytest.param(
        _stamp([A, B], sidecar='plans/y-prd.capability-manifest.yaml'), [A], [A, B], [A, B],
        {'kind': ResyncKind.DIVERGED},
        id='12b-stamp-for-another-sidecar-is-disregarded',
    ),
    pytest.param(None, [_full(A)], [A], None, _IN_SYNC, id='13-sparse-metadata-equals-full-twin'),
    pytest.param(
        _stamp([_full(A)]), [_full(A)], [A], [_full(A)], _IN_SYNC,
        id='13b-stamped-sparse-metadata-equals-full-twin',
    ),
    pytest.param(
        _stamp([A, B]), [A], [A, B], [A],
        {'kind': ResyncKind.AWAITING_LANDING, 'refresh_stamp': False},
        id='14-main-lags-a-worktree-stamp-awaiting-landing',
    ),
    pytest.param(
        _stamp([A, B]), [A], [A, B], None,
        {'kind': ResyncKind.FAST_FORWARD, 'target': ['cap-a'], 'removed': ['cap-b']},
        id='15-block-absent-at-main-at-stamp-so-main-moved',
    ),
]


@pytest.mark.parametrize(('stamp', 'sidecar_entries', 'metadata_entries', 'base_entries', 'expected'), _TABLE)
def test_decide_resync(stamp, sidecar_entries, metadata_entries, base_entries, expected):
    decision = decide_resync(
        sidecar=SIDECAR,
        label=LABEL,
        sidecar_entries=sidecar_entries,
        metadata_entries=metadata_entries,
        stamp=stamp,
        base_entries=base_entries,
    )
    actual = {}
    for attr in expected:
        value = getattr(decision, attr)
        if attr == 'target':
            value = [entry['name'] for entry in value]
        elif attr in {'to_screen', 'added', 'removed', 'changed'}:
            value = list(value)
        actual[attr] = value
    assert actual == expected


def test_a_fast_forward_target_keeps_sidecar_order_and_full_entries():
    decision = decide_resync(
        sidecar=SIDECAR, label=LABEL, sidecar_entries=[C, A], metadata_entries=[A],
        stamp=None, base_entries=None,
    )
    assert decision.kind is ResyncKind.FAST_FORWARD
    assert list(decision.target) == [_full(C), _full(A)]


def test_the_decision_is_frozen():
    decision = decide_resync(
        sidecar=SIDECAR, label=LABEL, sidecar_entries=[A], metadata_entries=[A],
        stamp=None, base_entries=None,
    )
    assert isinstance(decision, ResyncDecision)
    with pytest.raises(dataclasses.FrozenInstanceError):
        decision.kind = ResyncKind.DIVERGED  # type: ignore[misc]


def test_kinds_are_their_report_strings():
    assert [kind.value for kind in ResyncKind] == [
        'in_sync', 'fast_forward', 'metadata_ahead', 'awaiting_landing', 'diverged',
    ]
