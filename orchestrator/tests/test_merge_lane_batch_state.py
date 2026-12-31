"""The merge lane's batch state: alone, cleared, releases, scans and their rows (task 11051).

plans/merge-pool-batches-prd.md 6.4 and 6.6, driven only through BatchState's
public API over a real EventStore.
"""
from __future__ import annotations

from collections.abc import Callable, Collection, Sequence
from datetime import datetime
from pathlib import Path
from typing import Any

import pytest
from _merge_lane_fakes import RecordingEscalations
from shared.merge_evidence import (
    Check,
    CheckKind,
    Evidence,
    FailingChecks,
    MergeEvidenceDecodeError,
    NoEvidence,
    VerdictFacts,
)

from orchestrator.event_store import EventStore, EventType
from orchestrator.merge_evidence_config import MergeEvidenceConfig
from orchestrator.merge_lane.batch_rule import Kind
from orchestrator.merge_lane.batch_state import (
    MAX_SKIPPED_ROWS,
    Alone,
    AloneReason,
    BatchState,
    BatchStateViolation,
    ChangeRow,
    Conviction,
    LapseReason,
    MemberTip,
    RebuildFailure,
    RowChange,
    read_change_row,
)
from orchestrator.merge_lane.culprit_scan import (
    FailureEvidence,
    MemberVerdict,
    ScanInput,
    ScanMember,
    ScanOutcome,
    ScanVerdict,
)
from orchestrator.merge_lane.ports import escalation_port
from orchestrator.verify_categories import FailureCategory

_NOW = 1_800_000_000.0
_CHECK = Check(kind=CheckKind.TEST, module=None, test_id='tests/test_x.py::test_y')
_RED = VerdictFacts(
    evidence=Evidence.RED, no_evidence=None,
    failing=FailingChecks(checks=(_CHECK,), complete=True, blocker=None),
    duration_secs=60.0, host='local',
)
_EVIDENCE = FailureEvidence(category='test_failure', cause_hint='assert', report='1 failed')


def _none(reason: NoEvidence) -> VerdictFacts:
    return VerdictFacts(evidence=Evidence.NONE, no_evidence=reason, failing=None, duration_secs=1.0, host='local')


_PASS = VerdictFacts(evidence=Evidence.PASS, no_evidence=None, failing=None, duration_secs=60.0, host='local')


class Scene:
    def __init__(self, tmp_path: Path) -> None:
        self.store = EventStore(tmp_path / 'events.db', 'run-a')
        self.escalations = RecordingEscalations()
        self.state = BatchState(
            store=self.store,
            escalations=escalation_port(self.escalations),
            settings=MergeEvidenceConfig(),
            now=lambda: _NOW,
        )

    def rows(self) -> list[dict[str, Any]]:
        return [r['data'] for r in self.store.fetch_events_after([EventType.merge_batch_state], 0, 1000)]

    def changes(self) -> list[str]:
        return [row['change'] for row in self.rows()]


@pytest.fixture
def scene(tmp_path: Path) -> Scene:
    return Scene(tmp_path)


def _members(*pairs: tuple[str, str]) -> tuple[MemberTip, ...]:
    return tuple(MemberTip(rid, tip) for rid, tip in pairs)


def _scan(
    observation_id: str, *pairs: tuple[str, str], tree_task_ids: frozenset[str] = frozenset(),
) -> ScanInput:
    return ScanInput(
        observation_id=observation_id, root_commit='root', base_commit='root', tip_commit='tipsha',
        members=tuple(ScanMember(request_id=rid, tip=tip, own_tree=f'tree-{rid}') for rid, tip in pairs),
        checks=(_CHECK,), complete=True, tree_task_ids=tree_task_ids,
    )


def _verdict(members: dict[str, MemberVerdict]) -> ScanVerdict:
    culprits = {rid: (_CHECK,) for rid, v in members.items() if v is MemberVerdict.CULPRIT}
    return ScanVerdict(outcome=ScanOutcome.ATTRIBUTED, members=members, culprit_checks=culprits)


def _alone_ids(state: BatchState, ids: Sequence[str]) -> set[str]:
    return {rid for rid in ids if state.alone(rid)}


class TestAlone:

    def test_verify_alone_sends_each_request_alone(self, scene: Scene) -> None:
        scene.state.verify_alone(['a', 'b'], red_set='obs1', reason=AloneReason.UNSCANNABLE, scanning=False)

        assert scene.state.alone('a') and scene.state.alone('b')
        assert scene.state.alone_reason('a') == Alone(reason=AloneReason.UNSCANNABLE, red_set='obs1')

    def test_an_unknown_request_is_new_not_alone_not_in_scan(self, scene: Scene) -> None:
        assert not scene.state.alone('x')
        assert scene.state.kind('x', 'tip') is Kind.NEW
        assert not scene.state.in_scan('x')
        assert scene.state.cleared_at('x') is None

    def test_an_empty_member_list_is_refused(self, scene: Scene) -> None:
        with pytest.raises(BatchStateViolation):
            scene.state.verify_alone([], red_set='obs1', reason=AloneReason.UNSCANNABLE, scanning=False)

    def test_the_alone_row_carries_the_red_set_reason_and_scanning(self, scene: Scene) -> None:
        scene.state.verify_alone(['a', 'b'], red_set='obs1', reason=AloneReason.NO_EVIDENCE, scanning=False)

        [row] = scene.rows()
        assert row == {
            'change': 'alone', 'request_ids': ['a', 'b'], 'red_set': 'obs1',
            'reason': 'no_evidence', 'scanning': False,
        }


class TestReleaseRule:

    def _three_alone(self, scene: Scene) -> None:
        scene.state.verify_alone(['a', 'b', 'c'], red_set='obs1', reason=AloneReason.UNSCANNABLE, scanning=False)

    def test_a_blocked_member_releases_the_others_as_new(self, scene: Scene) -> None:
        self._three_alone(scene)

        released = scene.state.note_blocked('b')

        assert sorted(released) == ['a', 'c']
        assert _alone_ids(scene.state, ['a', 'c']) == set()
        assert scene.state.kind('a', 'tipA') is Kind.NEW

    def test_the_blocked_row_carries_kind_and_red_set(self, scene: Scene) -> None:
        self._three_alone(scene)

        scene.state.note_blocked('b')

        row = scene.rows()[-1]
        assert (row['change'], row['request_id'], row['kind'], row['red_set']) == ('blocked', 'b', 'new', 'obs1')

    def test_alone_with_no_red_set_is_never_released(self, scene: Scene) -> None:
        scene.state.verify_alone(['raised'], red_set=None, reason=AloneReason.VERIFY_RAISED, scanning=False)
        scene.state.verify_alone(['other'], red_set=None, reason=AloneReason.VERIFY_RAISED, scanning=False)

        assert scene.state.note_blocked('other') == ()
        assert scene.state.alone('raised')

    def test_forgetting_a_member_releases_nobody(self, scene: Scene) -> None:
        self._three_alone(scene)

        scene.state.forget('b')

        assert _alone_ids(scene.state, ['a', 'c']) == {'a', 'c'}


class TestNoteVerdict:

    def test_a_red_batch_sends_every_new_member_alone_as_unscannable(self, scene: Scene) -> None:
        scene.state.note_verdict(_members(('a', 'ta'), ('b', 'tb')), passed=False, facts=_RED, observation_id='obs1', scan=None, scanning=False, scan_busy=False)

        assert scene.state.alone_reason('a') == Alone(reason=AloneReason.UNSCANNABLE, red_set='obs1')
        assert scene.state.alone_reason('b') == Alone(reason=AloneReason.UNSCANNABLE, red_set='obs1')

    @pytest.mark.parametrize('facts', [
        _none(NoEvidence.TIMED_OUT), _none(NoEvidence.INFRA), _none(NoEvidence.SKIPPED), None,
    ], ids=['timed_out', 'infra', 'skipped', 'no_facts'])
    def test_no_evidence_sends_every_member_alone_as_no_evidence(
        self, scene: Scene, facts: VerdictFacts | None,
    ) -> None:
        scene.state.note_verdict(_members(('a', 'ta'), ('b', 'tb')), passed=False, facts=facts, observation_id='obs1', scan=None, scanning=False, scan_busy=False)

        assert scene.state.alone_reason('a') == Alone(reason=AloneReason.NO_EVIDENCE, red_set='obs1')
        assert scene.state.alone('b')

    @pytest.mark.parametrize('facts', [_PASS, _none(NoEvidence.TRIVIAL)], ids=['pass', 'trivial'])
    def test_a_pass_changes_nothing(self, scene: Scene, facts: VerdictFacts) -> None:
        scene.state.note_verdict(_members(('a', 'ta'), ('b', 'tb')), passed=True, facts=facts, observation_id='obs1', scan=None, scanning=False, scan_busy=False)

        assert _alone_ids(scene.state, ['a', 'b']) == set()
        assert scene.rows() == []

    def test_a_single_member_never_takes_the_fallback(self, scene: Scene) -> None:
        scene.state.note_verdict(_members(('a', 'ta')), passed=False, facts=_RED, observation_id='obs1', scan=None, scanning=False, scan_busy=False)

        assert not scene.state.alone('a')

    def test_no_observation_still_shares_one_red_set(self, scene: Scene) -> None:
        scene.state.note_verdict(_members(('a', 'ta'), ('b', 'tb')), passed=False, facts=_RED, observation_id=None, scan=None, scanning=False, scan_busy=False)

        red_a = scene.state.alone_reason('a')
        red_b = scene.state.alone_reason('b')
        assert red_a is not None and red_b is not None
        assert red_a.red_set is not None and red_a.red_set == red_b.red_set


class TestClearedAndTheFallback:

    def test_cleared_holds_at_its_tip_only(self, scene: Scene) -> None:
        scene.state.clear('c', 'tipC')

        assert scene.state.kind('c', 'tipC') is Kind.CLEARED
        assert scene.state.kind('c', 'other') is Kind.NEW
        assert scene.state.cleared_at('c') == 'tipC'

    def test_the_cleared_row_records_the_kind_it_had(self, scene: Scene) -> None:
        scene.state.clear('c', 'tipC')

        assert scene.rows() == [{'change': 'cleared', 'request_id': 'c', 'tip': 'tipC', 'kind': 'new'}]

    def test_new_members_go_alone_and_cleared_members_become_new(self, scene: Scene) -> None:
        scene.state.clear('d', 'td')
        scene.state.clear('e', 'te')

        scene.state.note_verdict(
            _members(('a', 'ta'), ('b', 'tb'), ('c', 'tc'), ('d', 'td'), ('e', 'te')),
            passed=False, facts=_RED, observation_id='obs1', scan=None, scanning=False, scan_busy=False,
        )

        assert _alone_ids(scene.state, 'abcde') == {'a', 'b', 'c'}
        assert {scene.state.kind('d', 'td'), scene.state.kind('e', 'te')} == {Kind.NEW}
        uncleared = scene.rows()[-1]
        assert (uncleared['change'], sorted(uncleared['request_ids']), uncleared['red_set'], uncleared['scanning']) == (
            'uncleared', ['d', 'e'], 'obs1', False,
        )

    def test_a_member_cleared_at_another_tip_goes_alone(self, scene: Scene) -> None:
        scene.state.clear('b', 'old')

        scene.state.note_verdict(_members(('a', 'ta'), ('b', 'tb')), passed=False, facts=_RED, observation_id='obs1', scan=None, scanning=False, scan_busy=False)

        assert scene.state.alone('b')


class TestOutcomes:

    def test_a_landing_is_recorded_with_the_kind_kept_by_forget(self, scene: Scene) -> None:
        scene.state.clear('c', 't')
        scene.state.note_verdict(_members(('c', 't')), passed=True, facts=_PASS, observation_id='obs1', scan=None, scanning=False, scan_busy=False)

        scene.state.forget('c')
        scene.state.note_outcome('c', landed=True)

        landed = [row for row in scene.rows() if row['change'] == 'landed']
        assert landed == [{'change': 'landed', 'request_id': 'c', 'kind': 'cleared'}]

    def test_an_outcome_that_is_not_a_landing_writes_nothing(self, scene: Scene) -> None:
        scene.state.forget('c')

        scene.state.note_outcome('c', landed=False)

        assert scene.rows() == []

    def test_an_outcome_with_no_forget_records_the_live_kind(self, scene: Scene) -> None:
        scene.state.clear('c', 't')
        scene.state.note_verdict(_members(('c', 't')), passed=True, facts=_PASS, observation_id='obs1', scan=None, scanning=False, scan_busy=False)

        scene.state.note_outcome('c', landed=True)

        assert scene.rows()[-1] == {'change': 'landed', 'request_id': 'c', 'kind': 'cleared'}

    def test_the_kept_kind_outlives_checkpoints_until_the_outcome(self, tmp_path: Path) -> None:
        store = EventStore(tmp_path / 'events.db', 'run-a')
        state = _state(store, RecordingEscalations(), checkpoint_every=1)
        state.clear('c', 't')
        state.note_verdict(_members(('c', 't')), passed=True, facts=_PASS, observation_id='obs1', scan=None, scanning=False, scan_busy=False)

        state.forget('c')
        state.clear('x', 'tx')
        state.clear('y', 'ty')
        state.note_outcome('c', landed=True)

        landed = [r['data'] for r in store.fetch_events_after([EventType.merge_batch_state], 0, 1000)
                  if r['data']['change'] == 'landed']
        assert landed == [{'change': 'landed', 'request_id': 'c', 'kind': 'cleared'}]

    def test_note_blocked_writes_one_blocked_row(self, scene: Scene) -> None:
        scene.state.note_blocked('solo')

        assert scene.rows() == [
            {'change': 'blocked', 'request_id': 'solo', 'kind': 'new', 'red_set': None, 'released': []},
        ]

    def test_forget_with_no_persisted_state_writes_no_row(self, scene: Scene) -> None:
        scene.state.forget('nobody')

        assert scene.rows() == []

    def test_forget_with_persisted_state_writes_one_forgotten_row(self, scene: Scene) -> None:
        scene.state.clear('c', 't')

        scene.state.forget('c')

        assert scene.changes() == ['cleared', 'forgotten']
        assert scene.state.cleared_at('c') is None


class TestScans:

    def test_begin_scan_puts_each_member_in_scan(self, scene: Scene) -> None:
        scan = _scan('obs1', ('a', 'ta'), ('b', 'tb'))

        scene.state.begin_scan(scan)

        assert scene.state.in_scan('a') and scene.state.in_scan('b')
        assert scene.state.open_scans() == (scan,)
        assert scene.changes() == ['scan_begun']

    def test_a_scan_for_an_open_observation_is_refused(self, scene: Scene) -> None:
        scene.state.begin_scan(_scan('obs1', ('a', 'ta')))

        with pytest.raises(BatchStateViolation):
            scene.state.begin_scan(_scan('obs1', ('b', 'tb')))

    def test_a_culprit_gets_a_pending_conviction_and_stays_in_scan(self, scene: Scene) -> None:
        scene.state.begin_scan(_scan('obs1', ('a', 'ta'), ('b', 'tb')))

        scene.state.apply_scan(
            'obs1', _verdict({'a': MemberVerdict.CULPRIT, 'b': MemberVerdict.CLEARED}), {'a': _EVIDENCE},
        )

        assert scene.state.pending_convictions() == {'a': Conviction(tip='ta', evidence=_EVIDENCE, checks=(_CHECK,))}
        assert scene.state.in_scan('a')
        assert not scene.state.in_scan('b')
        assert scene.state.kind('b', 'tb') is Kind.CLEARED
        assert scene.state.open_scans() == ()
        assert scene.changes() == ['scan_begun', 'scan_applied']

    def test_released_twice_sends_a_request_alone(self, scene: Scene) -> None:
        scene.state.clear('a', 'ta')
        scene.state.begin_scan(_scan('obs1', ('a', 'ta'), ('b', 'tb')))
        scene.state.apply_scan('obs1', _verdict({'a': MemberVerdict.RELEASED, 'b': MemberVerdict.RELEASED}), {})

        assert not scene.state.alone('a')
        assert scene.state.kind('a', 'ta') is Kind.NEW

        scene.state.begin_scan(_scan('obs2', ('a', 'ta'), ('c', 'tc')))
        scene.state.apply_scan('obs2', _verdict({'a': MemberVerdict.RELEASED, 'c': MemberVerdict.CLEARED}), {})

        assert scene.state.alone_reason('a') == Alone(reason=AloneReason.RELEASED_TWICE, red_set=None)

    def test_fallback_members_take_the_fallback(self, scene: Scene) -> None:
        scene.state.clear('b', 'tb')
        scene.state.begin_scan(_scan('obs1', ('a', 'ta'), ('b', 'tb'), ('c', 'tc')))

        scene.state.apply_scan(
            'obs1',
            _verdict({'a': MemberVerdict.FALLBACK, 'b': MemberVerdict.FALLBACK, 'c': MemberVerdict.CLEARED}),
            {},
        )

        assert scene.state.alone_reason('a') == Alone(reason=AloneReason.SCAN_FALLBACK, red_set='obs1')
        assert not scene.state.alone('b')
        assert scene.state.kind('b', 'tb') is Kind.NEW

    def test_applying_a_scan_that_is_not_open_is_refused(self, scene: Scene) -> None:
        with pytest.raises(BatchStateViolation):
            scene.state.apply_scan('obs9', _verdict({'a': MemberVerdict.CLEARED}), {})

    def test_abandoning_a_scan_sends_every_member_to_the_fallback(self, scene: Scene) -> None:
        scene.state.begin_scan(_scan('obs1', ('a', 'ta'), ('b', 'tb')))

        scene.state.abandon_scan('obs1')

        assert _alone_ids(scene.state, ['a', 'b']) == {'a', 'b'}
        assert scene.state.alone_reason('a') == Alone(reason=AloneReason.SCAN_FALLBACK, red_set='obs1')
        assert scene.state.open_scans() == ()
        assert scene.changes() == ['scan_begun', 'scan_abandoned']

    def test_an_applied_conviction_leaves_the_scan(self, scene: Scene) -> None:
        scene.state.begin_scan(_scan('obs1', ('a', 'ta'), ('b', 'tb')))
        scene.state.apply_scan('obs1', _verdict({'a': MemberVerdict.CULPRIT, 'b': MemberVerdict.CLEARED}), {'a': _EVIDENCE})

        scene.state.conviction_applied('a')

        assert scene.state.pending_convictions() == {}
        assert not scene.state.in_scan('a')
        assert scene.rows()[-1] == {'change': 'convicted', 'request_id': 'a', 'kind': 'new'}

    def test_forget_lapses_a_pending_conviction(self, scene: Scene) -> None:
        scene.state.begin_scan(_scan('obs1', ('a', 'ta'), ('b', 'tb')))
        scene.state.apply_scan('obs1', _verdict({'a': MemberVerdict.CULPRIT, 'b': MemberVerdict.CLEARED}), {'a': _EVIDENCE})

        scene.state.forget('a')

        assert scene.state.pending_convictions() == {}
        assert not scene.state.in_scan('a')


class TestRowsPerChange:

    def test_each_change_writes_one_row(self, scene: Scene) -> None:
        scene.state.verify_alone(['a'], red_set='o', reason=AloneReason.UNSCANNABLE, scanning=False)
        scene.state.unclear(['b'], red_set='o', scanning=False)
        scene.state.clear('c', 'tc')
        scene.state.note_blocked('a')
        scene.state.note_outcome('c', landed=True)
        scene.state.forget('c')

        assert scene.changes() == ['alone', 'uncleared', 'cleared', 'blocked', 'landed', 'forgotten']

    def test_each_row_reads_back_as_its_change_row(self, scene: Scene) -> None:
        scene.state.verify_alone(['a'], red_set='o', reason=AloneReason.UNSCANNABLE, scanning=True)
        scene.state.unclear(['b'], red_set='o', scanning=False)
        scene.state.clear('c', 'tc')
        scene.state.note_blocked('a')
        scene.state.note_outcome('c', landed=True)
        scene.state.forget('c')

        assert [read_change_row(row) for row in scene.rows()] == [
            ChangeRow(
                RowChange.ALONE, kind=None, red_set='o', scanning=True, request_ids=('a',), tip=None,
                observation_id=None, alone_reason=AloneReason.UNSCANNABLE,
            ),
            ChangeRow(
                RowChange.UNCLEARED, kind=None, red_set='o', scanning=False, request_ids=('b',), tip=None,
                observation_id=None, alone_reason=None,
            ),
            ChangeRow(
                RowChange.CLEARED, kind=Kind.NEW, red_set=None, scanning=None, request_ids=('c',), tip='tc',
                observation_id=None, alone_reason=None,
            ),
            ChangeRow(
                RowChange.BLOCKED, kind=Kind.NEW, red_set='o', scanning=None, request_ids=('a',), tip=None,
                observation_id=None, alone_reason=None,
            ),
            ChangeRow(
                RowChange.LANDED, kind=Kind.NEW, red_set=None, scanning=None, request_ids=('c',), tip=None,
                observation_id=None, alone_reason=None,
            ),
            ChangeRow(
                RowChange.FORGOTTEN, kind=None, red_set=None, scanning=None, request_ids=('c',), tip=None,
                observation_id=None, alone_reason=None,
            ),
        ]

    def test_each_scan_and_conviction_row_reads_back_as_its_change_row(self, scene: Scene) -> None:
        _convict_a(scene.state)
        scene.state.conviction_applied('a')
        scene.state.begin_scan(_scan('obs2', ('c', 'tc'), ('d', 'td')))
        scene.state.apply_scan('obs2', _verdict({'c': MemberVerdict.CULPRIT, 'd': MemberVerdict.CLEARED}), {'c': _EVIDENCE})
        scene.state.lapse_conviction('c', LapseReason.MOVED, 'tc-new')
        scene.state.begin_scan(_scan('obs3', ('e', 'te')))
        scene.state.abandon_scan('obs3')

        rows = [read_change_row(row) for row in scene.rows()]

        assert [(r.change, r.request_ids, r.tip, r.observation_id, r.alone_reason) for r in rows] == [
            (RowChange.SCAN_BEGUN, ('a', 'b'), None, 'obs1', None),
            (RowChange.SCAN_APPLIED, (), None, 'obs1', None),
            (RowChange.CONVICTED, ('a',), None, None, None),
            (RowChange.SCAN_BEGUN, ('c', 'd'), None, 'obs2', None),
            (RowChange.SCAN_APPLIED, (), None, 'obs2', None),
            (RowChange.LAPSED, ('c',), 'tc-new', None, None),
            (RowChange.SCAN_BEGUN, ('e',), None, 'obs3', None),
            (RowChange.SCAN_ABANDONED, (), None, 'obs3', None),
        ]
        assert [(r.kind, r.red_set, r.scanning) for r in rows] == [
            (None, None, None), (None, None, None), (Kind.NEW, None, None), (None, None, None),
            (None, None, None), (None, None, None), (None, None, None), (None, None, None),
        ]

    def test_a_malformed_row_is_refused_naming_its_field(self) -> None:
        with pytest.raises(MergeEvidenceDecodeError) as raised:
            read_change_row({'change': 'landed', 'request_id': 'x'})
        assert raised.value.field == 'kind'


# ---------------------------------------------------------------------------
# Part B: persistence (6.6)
# ---------------------------------------------------------------------------


def _state(store: Any, escalations: RecordingEscalations, *, checkpoint_every: int = 50) -> BatchState:
    return BatchState(
        store=store,
        escalations=escalation_port(escalations),
        settings=MergeEvidenceConfig(checkpoint_every=checkpoint_every),
        now=lambda: _NOW,
    )


def _checkpoints(store: EventStore) -> list[dict[str, Any]]:
    return store.fetch_events_after([EventType.merge_batch_state_checkpoint], 0, 1000)


def _rebuild_rows(store: EventStore) -> list[dict[str, Any]]:
    return [r['data'] for r in store.fetch_events_after([EventType.merge_batch_state_rebuild], 0, 1000)]


_IDS = ('a', 'b', 'c', 'd', 'e', 'f', 'g')
_TIPS = {rid: f't{rid}' for rid in _IDS}


def _answers(state: BatchState) -> dict[str, Any]:
    return {
        'alone': {rid: state.alone_reason(rid) for rid in _IDS},
        'kind': {rid: state.kind(rid, _TIPS[rid]) for rid in _IDS},
        'cleared_at': {rid: state.cleared_at(rid) for rid in _IDS},
        'in_scan': {rid: state.in_scan(rid) for rid in _IDS},
        'convictions': dict(state.pending_convictions()),
        'scans': state.open_scans(),
    }


def _record_a_history(state: BatchState) -> None:
    """Alone in a red set, cleared, released once, a pending conviction and an open scan."""
    state.verify_alone(['a', 'b'], red_set='obs1', reason=AloneReason.UNSCANNABLE, scanning=False)
    state.clear('c', 'tc')
    state.begin_scan(_scan('obs2', ('d', 'td'), ('e', 'te')))
    state.apply_scan('obs2', _verdict({'d': MemberVerdict.CULPRIT, 'e': MemberVerdict.RELEASED}), {'d': _EVIDENCE})
    state.begin_scan(_scan('obs3', ('f', 'tf'), ('g', 'tg')))


class _Store:
    """A BatchStateStore over a real EventStore whose reads and writes a test can make fail."""

    def __init__(self, inner: EventStore) -> None:
        self.inner = inner
        self.newest_raises: Exception | None = None
        self.tail_full = False
        self.writes: list[bool] = []

    def emit_checked(self, event_type: EventType, *, data: dict | None = None) -> bool:
        if self.writes:
            return self.writes.pop(0)
        return self.inner.emit_checked(event_type, data=data)

    def fetch_newest(self, event_type: EventType) -> dict | None:
        if self.newest_raises is not None:
            raise self.newest_raises
        return self.inner.fetch_newest(event_type)

    def fetch_events_after(self, event_types: Collection[EventType], after_id: int, limit: int) -> list[dict]:
        if self.tail_full:
            row = {'change': 'forgotten', 'request_id': 'x'}
            return [{'id': i + 1, 'timestamp': '2026-12-10T00:00:00+00:00', 'run_id': 'r', 'data': row}
                    for i in range(limit)]
        return self.inner.fetch_events_after(event_types, after_id, limit)


def _l1s(escalations: RecordingEscalations) -> list[Any]:
    return [e for e in escalations.filed if e.level == 1]


class TestCheckpoints:

    def test_one_checkpoint_every_checkpoint_every_changes(self, tmp_path: Path) -> None:
        store = EventStore(tmp_path / 'events.db', 'run-a')
        state = _state(store, RecordingEscalations(), checkpoint_every=3)

        for n in range(8):
            state.clear(f'r{n}', f't{n}')

        assert len(_checkpoints(store)) == 2

    def test_outcome_rows_count_as_changes(self, tmp_path: Path) -> None:
        store = EventStore(tmp_path / 'events.db', 'run-a')
        state = _state(store, RecordingEscalations(), checkpoint_every=3)

        state.note_outcome('a', landed=True)
        state.note_outcome('b', landed=True)
        state.note_outcome('c', landed=True)

        assert len(_checkpoints(store)) == 1

    def test_the_checkpoint_holds_the_persisted_tables(self, tmp_path: Path) -> None:
        store = EventStore(tmp_path / 'events.db', 'run-a')
        state = _state(store, RecordingEscalations(), checkpoint_every=6)
        _record_a_history(state)
        state.forget('zz')
        state.note_outcome('other', landed=True)

        newest = store.fetch_newest(EventType.merge_batch_state_checkpoint)

        assert newest is not None
        data = newest['data']
        assert data['alone'] == {
            'a': {'reason': 'unscannable', 'red_set': 'obs1'}, 'b': {'reason': 'unscannable', 'red_set': 'obs1'},
        }
        assert data['cleared'] == {'c': 'tc'}
        assert data['releases'] == {'e': 1}
        assert list(data['convictions']) == ['d']
        assert [scan['observation_id'] for scan in data['scans']] == ['obs3']
        assert 'zz' not in str(data)


class _StrSubclass(str):
    """A value the row encoders pass through and the decoder refuses, which json.dumps writes as a plain str."""


class TestRebuild:

    @pytest.mark.parametrize('checkpoint_every', [3, 1000], ids=['checkpointed', 'tail_only'])
    def test_a_rebuild_answers_as_the_state_it_rebuilds(self, tmp_path: Path, checkpoint_every: int) -> None:
        first = _state(EventStore(tmp_path / 'events.db', 'run-a'), RecordingEscalations(),
                       checkpoint_every=checkpoint_every)
        _record_a_history(first)

        second = _state(EventStore(tmp_path / 'events.db', 'run-b'), RecordingEscalations())
        report = second.rebuild(set(_IDS))

        assert report.ok
        assert _answers(second) == _answers(first)

    @pytest.mark.defect('followup:13738:b2b0cc587f9b6a4f')
    def test_a_change_the_decoder_refuses_is_not_written_for_a_rebuild_to_replay(self, tmp_path: Path) -> None:
        first = _state(EventStore(tmp_path / 'events.db', 'run-a'), RecordingEscalations())
        first.begin_scan(_scan('obs1', ('a', 'ta'), ('b', 'tb')))
        evidence = FailureEvidence(category='test_failure', cause_hint='assert', report=_StrSubclass('1 failed'))

        with pytest.raises(MergeEvidenceDecodeError) as refused:
            first.apply_scan('obs1', _verdict({'a': MemberVerdict.CULPRIT, 'b': MemberVerdict.CLEARED}), {'a': evidence})
        first.abandon_scan('obs1')

        store = EventStore(tmp_path / 'events.db', 'run-b')
        second = _state(store, RecordingEscalations())
        report = second.rebuild(set(_IDS))

        assert refused.value.field == 'evidence.a.report'
        assert report.ok
        assert _answers(second) == _answers(first)
        written = store.fetch_events_after([EventType.merge_batch_state], 0, 1000)
        assert [row['data']['change'] for row in written] == ['scan_begun', 'scan_abandoned']

    @pytest.mark.parametrize('checkpoint_every', [1, 1000], ids=['checkpointed', 'tail_only'])
    def test_a_conviction_with_a_failure_category_rebuilds_as_it_was_applied(
        self, tmp_path: Path, checkpoint_every: int,
    ) -> None:
        first = _state(EventStore(tmp_path / 'events.db', 'run-a'), RecordingEscalations(),
                       checkpoint_every=checkpoint_every)
        first.begin_scan(_scan('obs1', ('a', 'ta'), ('b', 'tb')))
        evidence = FailureEvidence(category=FailureCategory.TEST_FAILURE, cause_hint='assert', report='1 failed')
        first.apply_scan('obs1', _verdict({'a': MemberVerdict.CULPRIT, 'b': MemberVerdict.CLEARED}), {'a': evidence})

        second = _state(EventStore(tmp_path / 'events.db', 'run-b'), RecordingEscalations())
        assert second.rebuild({'a', 'b'}).ok

        live, replayed = first.pending_convictions()['a'], second.pending_convictions()['a']
        assert live == replayed
        assert type(live.evidence.category) is type(replayed.evidence.category)
        assert live.evidence.category == 'test_failure'

    @pytest.mark.parametrize('checkpoint_every', [1, 1000], ids=['checkpointed', 'tail_only'])
    def test_an_open_scan_rebuilds_with_its_tree_s_tasks(self, tmp_path: Path, checkpoint_every: int) -> None:
        live = _state(EventStore(tmp_path / 'events.db', 'run-a'), RecordingEscalations(),
                      checkpoint_every=checkpoint_every)
        live.begin_scan(_scan('obs1', ('a', 'ta'), ('b', 'tb'), tree_task_ids=frozenset({'task-a', 'task-b'})))

        rebuilt = _state(EventStore(tmp_path / 'events.db', 'run-b'), RecordingEscalations())
        assert rebuilt.rebuild({'a', 'b'}).ok

        assert rebuilt.open_scans()[0].tree_task_ids == frozenset({'task-a', 'task-b'})

    def test_a_scan_row_written_before_the_key_existed_rebuilds_with_no_tree_tasks(self, tmp_path: Path) -> None:
        live = EventStore(tmp_path / 'live.db', 'run-a')
        _state(live, RecordingEscalations()).begin_scan(
            _scan('obs1', ('a', 'ta'), ('b', 'tb'), tree_task_ids=frozenset({'task-a', 'task-b'})),
        )
        planted = EventStore(tmp_path / 'events.db', 'run-a')
        for row in live.fetch_events_after([EventType.merge_batch_state], 0, 1000):
            scan = {key: value for key, value in row['data']['scan'].items() if key != 'tree_task_ids'}
            planted.emit(EventType.merge_batch_state, data={**row['data'], 'scan': scan})

        rebuilt = _state(EventStore(tmp_path / 'events.db', 'run-b'), RecordingEscalations())
        report = rebuilt.rebuild({'a', 'b'})

        assert (report.ok, report.rows_skipped) == (True, 0)
        assert rebuilt.open_scans()[0].tree_task_ids == frozenset()

    def test_two_rebuilds_agree(self, tmp_path: Path) -> None:
        _record_a_history(_state(EventStore(tmp_path / 'events.db', 'run-a'), RecordingEscalations(),
                                 checkpoint_every=4))

        one = _state(EventStore(tmp_path / 'events.db', 'run-b'), RecordingEscalations())
        one.rebuild(set(_IDS))
        two = _state(EventStore(tmp_path / 'events.db', 'run-c'), RecordingEscalations())
        two.rebuild(set(_IDS))

        assert _answers(one) == _answers(two)

    def test_a_request_not_recovered_comes_back_new(self, tmp_path: Path) -> None:
        _record_a_history(_state(EventStore(tmp_path / 'events.db', 'run-a'), RecordingEscalations()))

        second = _state(EventStore(tmp_path / 'events.db', 'run-b'), RecordingEscalations())
        second.rebuild({'b', 'e'})

        assert not second.alone('a') and second.alone('b')
        assert second.kind('c', 'tc') is Kind.NEW
        assert second.pending_convictions() == {}
        assert second.open_scans() == ()

    def test_a_released_red_set_stays_released(self, tmp_path: Path) -> None:
        first = _state(EventStore(tmp_path / 'events.db', 'run-a'), RecordingEscalations())
        first.verify_alone(['a', 'b', 'c'], red_set='obs1', reason=AloneReason.UNSCANNABLE, scanning=False)
        first.note_blocked('b')

        second = _state(EventStore(tmp_path / 'events.db', 'run-b'), RecordingEscalations())
        second.rebuild({'a', 'b', 'c'})

        assert not second.alone('a') and not second.alone('c')

    def test_the_rebuild_reports_and_writes_one_rebuild_row(self, tmp_path: Path) -> None:
        _record_a_history(_state(EventStore(tmp_path / 'events.db', 'run-a'), RecordingEscalations(),
                                 checkpoint_every=3))
        store = EventStore(tmp_path / 'events.db', 'run-b')
        checkpoint = store.fetch_newest(EventType.merge_batch_state_checkpoint)
        assert checkpoint is not None

        report = _state(store, RecordingEscalations()).rebuild(set(_IDS))

        age = _NOW - datetime.fromisoformat(checkpoint['timestamp']).timestamp()
        assert (report.ok, report.reason, report.rows_applied, report.rows_skipped) == (True, None, 2, 0)
        assert report.checkpoint_age_secs == pytest.approx(age)
        assert _rebuild_rows(store) == [{
            'ok': True, 'reason': None, 'checkpoint_age_secs': report.checkpoint_age_secs,
            'rows_applied': 2, 'rows_skipped': 0,
        }]

    def test_a_fresh_checkpoint_follows_every_rebuild(self, tmp_path: Path) -> None:
        _record_a_history(_state(EventStore(tmp_path / 'events.db', 'run-a'), RecordingEscalations()))
        _state(EventStore(tmp_path / 'events.db', 'run-b'), RecordingEscalations()).rebuild(set(_IDS))

        third = _state(EventStore(tmp_path / 'events.db', 'run-c'), RecordingEscalations())
        report = third.rebuild(set(_IDS))

        assert (report.ok, report.rows_applied) == (True, 0)
        assert third.alone('a') and third.cleared_at('c') is not None

    def test_up_to_the_skip_limit_undecodable_rows_are_skipped(self, tmp_path: Path) -> None:
        store = EventStore(tmp_path / 'events.db', 'run-a')
        state = _state(store, RecordingEscalations())
        state.clear('c', 'tc')
        for _ in range(MAX_SKIPPED_ROWS):
            store.emit(EventType.merge_batch_state, data={'change': 'nonsense'})

        report = _state(EventStore(tmp_path / 'events.db', 'run-b'), RecordingEscalations()).rebuild({'c'})

        assert (report.ok, report.rows_applied, report.rows_skipped) == (True, 1, MAX_SKIPPED_ROWS)

    def test_a_scan_row_whose_culprit_has_no_evidence_is_skipped(self, tmp_path: Path) -> None:
        live = EventStore(tmp_path / 'live.db', 'run-a')
        state = _state(live, RecordingEscalations())
        state.begin_scan(_scan('obs1', ('a', 'ta'), ('b', 'tb')))
        state.apply_scan('obs1', _verdict({'a': MemberVerdict.CULPRIT, 'b': MemberVerdict.CLEARED}), {'a': _EVIDENCE})
        begun, applied = (r['data'] for r in live.fetch_events_after([EventType.merge_batch_state], 0, 1000))
        planted = EventStore(tmp_path / 'events.db', 'run-a')
        planted.emit(EventType.merge_batch_state, data=begun)
        planted.emit(EventType.merge_batch_state, data={**applied, 'evidence': {}})

        rebuilt = _state(EventStore(tmp_path / 'events.db', 'run-b'), RecordingEscalations())
        report = rebuilt.rebuild({'a', 'b'})

        assert (report.ok, report.rows_applied, report.rows_skipped) == (True, 1, 1)
        assert rebuilt.pending_convictions() == {}
        assert [scan.observation_id for scan in rebuilt.open_scans()] == ['obs1']

    def test_rebuilt_ok_is_none_before_a_rebuild(self, tmp_path: Path) -> None:
        state = _state(EventStore(tmp_path / 'events.db', 'run-a'), RecordingEscalations())

        assert state.rebuilt_ok is None
        state.rebuild(set())
        assert state.rebuilt_ok is True

    def test_with_no_store_the_rebuild_is_empty_and_ok(self) -> None:
        state = _state(None, RecordingEscalations())

        report = state.rebuild({'a'})

        assert report.ok and not state.alone('a')


def _plant_checkpoint_garbage(store: EventStore, store_port: _Store) -> None:
    store.emit(EventType.merge_batch_state_checkpoint, data={'alone': 'not a mapping'})


def _plant_skips(store: EventStore, store_port: _Store) -> None:
    for _ in range(MAX_SKIPPED_ROWS + 1):
        store.emit(EventType.merge_batch_state, data={'change': 'nonsense'})


def _newest_raises(store: EventStore, store_port: _Store) -> None:
    store_port.newest_raises = OSError('disk gone')


def _newest_raises_a_fault_of_its_own(store: EventStore, store_port: _Store) -> None:
    """A store that is no database at all (an EventStore subclass that never opened one) raises its own error."""
    store_port.newest_raises = AttributeError("'_FakeEventStore' object has no attribute 'db_path'")


def _tail_full(store: EventStore, store_port: _Store) -> None:
    store_port.tail_full = True


_FAILURES = pytest.mark.parametrize(('break_it', 'reason'), [
    (_plant_checkpoint_garbage, RebuildFailure.CHECKPOINT_UNDECODABLE),
    (_newest_raises, RebuildFailure.READ_FAILED),
    (_newest_raises_a_fault_of_its_own, RebuildFailure.READ_FAILED),
    (_plant_skips, RebuildFailure.TOO_MANY_SKIPPED),
    (_tail_full, RebuildFailure.TAIL_FULL),
], ids=['checkpoint_undecodable', 'read_raises', 'read_raises_its_own_fault', 'too_many_skipped', 'tail_full'])


class TestRebuildFailure:

    def _broken(self, tmp_path: Path, break_it: Callable[[EventStore, _Store], None]) -> tuple[_Store, Any]:
        _record_a_history(_state(EventStore(tmp_path / 'events.db', 'run-a'), RecordingEscalations()))
        store = EventStore(tmp_path / 'events.db', 'run-b')
        port = _Store(store)
        break_it(store, port)
        return port, store

    @_FAILURES
    def test_a_failed_rebuild_starts_empty_and_files_one_l1(
        self, tmp_path: Path, break_it: Callable[[EventStore, _Store], None], reason: RebuildFailure,
    ) -> None:
        port, store = self._broken(tmp_path, break_it)
        escalations = RecordingEscalations()
        state = _state(port, escalations)

        report = state.rebuild(set(_IDS))

        assert (report.ok, report.reason) == (False, reason)
        assert _answers(state)['alone'] == dict.fromkeys(_IDS)
        assert state.open_scans() == ()
        assert len(_l1s(escalations)) == 1
        assert _rebuild_rows(store)[-1]['ok'] is False
        assert _rebuild_rows(store)[-1]['reason'] == reason.value
        assert state.rebuilt_ok is False

    @_FAILURES
    def test_the_next_start_rebuilds_from_the_fresh_checkpoint(
        self, tmp_path: Path, break_it: Callable[[EventStore, _Store], None], reason: RebuildFailure,
    ) -> None:
        port, _ = self._broken(tmp_path, break_it)
        _state(port, RecordingEscalations()).rebuild(set(_IDS))

        report = _state(EventStore(tmp_path / 'events.db', 'run-c'), RecordingEscalations()).rebuild(set(_IDS))

        assert (report.ok, report.rows_applied) == (True, 0)


class TestWriteFailures:

    def test_three_failed_writes_in_a_row_file_one_l1(self, tmp_path: Path) -> None:
        port = _Store(EventStore(tmp_path / 'events.db', 'run-a'))
        escalations = RecordingEscalations()
        state = _state(port, escalations)
        port.writes = [False, False, False]

        for rid in ('a', 'b', 'c'):
            state.clear(rid, 't')

        assert len(_l1s(escalations)) == 1
        assert (state.cleared_at('a'), state.cleared_at('c')) == ('t', 't')

    def test_a_success_resets_the_streak(self, tmp_path: Path) -> None:
        port = _Store(EventStore(tmp_path / 'events.db', 'run-a'))
        escalations = RecordingEscalations()
        state = _state(port, escalations)
        port.writes = [False, False, True, False, False]

        for n in range(5):
            state.clear(f'r{n}', 't')

        assert _l1s(escalations) == []

        port.writes = [False]
        state.clear('r5', 't')
        assert len(_l1s(escalations)) == 1

        port.writes = [True, False, False, False]
        for n in range(4):
            state.clear(f's{n}', 't')
        assert len(_l1s(escalations)) == 2


# ---------------------------------------------------------------------------
# Part C: routing a red batch to a scan or the fallback, and lapsing (6.4, task 11052)
# ---------------------------------------------------------------------------


def _scan_row(scan: ScanInput) -> dict[str, Any]:
    return {
        'observation_id': scan.observation_id, 'root_commit': scan.root_commit, 'base_commit': scan.base_commit,
        'tip_commit': scan.tip_commit,
        'members': [{'request_id': m.request_id, 'tip': m.tip, 'own_tree': m.own_tree} for m in scan.members],
        'checks': [c.to_event_data() for c in scan.checks], 'complete': scan.complete,
        'red_test_modules': sorted(scan.red_test_modules),
        'tree_task_ids': sorted(scan.tree_task_ids),
    }


_ROUTED = (('a', 'ta'), ('b', 'tb'), ('c', 'tc'))


class TestRouting:

    def test_a_scannable_red_batch_begins_its_scan(self, scene: Scene) -> None:
        scan = _scan('obs1', *_ROUTED, tree_task_ids=frozenset({'task-a', 'task-b'}))

        began = scene.state.note_verdict(
            _members(*_ROUTED), passed=False, facts=_RED, observation_id='obs1',
            scan=scan, scanning=True, scan_busy=False,
        )

        assert began is True
        assert scene.state.open_scans() == (scan,)
        assert all(scene.state.in_scan(rid) for rid in 'abc')
        assert _alone_ids(scene.state, 'abc') == set()
        assert scene.rows() == [{'change': 'scan_begun', 'scan': _scan_row(scan)}]
        assert scene.rows()[0]['scan']['tree_task_ids'] == ['task-a', 'task-b']

    @pytest.mark.parametrize(('facts', 'with_scan', 'scanning', 'busy', 'reason'), [
        (_RED, True, False, False, AloneReason.UNSCANNABLE),
        (_RED, False, True, False, AloneReason.UNSCANNABLE),
        (_RED, True, True, True, AloneReason.SCAN_BUSY),
        (_none(NoEvidence.TIMED_OUT), True, True, False, AloneReason.NO_EVIDENCE),
        (_none(NoEvidence.TIMED_OUT), False, False, False, AloneReason.NO_EVIDENCE),
    ], ids=['scanning_off', 'no_candidate', 'queue_full', 'timed_out', 'timed_out_scanning_off'])
    def test_what_cannot_be_scanned_takes_the_fallback(
        self, scene: Scene, facts: VerdictFacts, with_scan: bool, scanning: bool, busy: bool, reason: AloneReason,
    ) -> None:
        scene.state.clear('c', 'tc')

        began = scene.state.note_verdict(
            _members(*_ROUTED), passed=False, facts=facts, observation_id='obs1',
            scan=_scan('obs1', *_ROUTED) if with_scan else None, scanning=scanning, scan_busy=busy,
        )

        assert began is False
        assert scene.state.open_scans() == ()
        assert scene.state.alone_reason('a') == Alone(reason=reason, red_set='obs1')
        assert scene.state.alone_reason('b') == Alone(reason=reason, red_set='obs1')
        assert not scene.state.alone('c')
        assert scene.state.kind('c', 'tc') is Kind.NEW
        alone, uncleared = scene.rows()[-2:]
        assert alone == {
            'change': 'alone', 'request_ids': ['a', 'b'], 'red_set': 'obs1', 'reason': reason.value,
            'scanning': scanning,
        }
        assert uncleared == {'change': 'uncleared', 'request_ids': ['c'], 'red_set': 'obs1', 'scanning': scanning}

    @pytest.mark.parametrize('members', [_ROUTED, _ROUTED[:1]], ids=['passed', 'single'])
    def test_a_pass_or_a_single_changes_nothing(self, scene: Scene, members: tuple[tuple[str, str], ...]) -> None:
        passed = len(members) > 1
        began = scene.state.note_verdict(
            _members(*members), passed=passed, facts=_PASS if passed else _RED, observation_id='obs1',
            scan=_scan('obs1', *members), scanning=True, scan_busy=False,
        )

        assert began is False
        assert scene.rows() == []
        assert scene.state.open_scans() == ()


def _convict_a(state: BatchState) -> None:
    state.begin_scan(_scan('obs1', ('a', 'ta'), ('b', 'tb')))
    state.apply_scan('obs1', _verdict({'a': MemberVerdict.CULPRIT, 'b': MemberVerdict.CLEARED}), {'a': _EVIDENCE})


class TestLapse:

    def test_a_lapsed_conviction_leaves_the_scan_and_keeps_its_releases(self, scene: Scene) -> None:
        scene.state.begin_scan(_scan('obs0', ('a', 'ta'), ('x', 'tx')))
        scene.state.apply_scan('obs0', _verdict({'a': MemberVerdict.RELEASED, 'x': MemberVerdict.CLEARED}), {})
        _convict_a(scene.state)

        scene.state.lapse_conviction('a', LapseReason.MOVED, 'ta-new')

        assert scene.state.pending_convictions() == {}
        assert not scene.state.in_scan('a')
        assert scene.rows()[-1] == {'change': 'lapsed', 'request_id': 'a', 'reason': 'moved', 'tip': 'ta-new'}
        scene.state.begin_scan(_scan('obs2', ('a', 'ta'), ('y', 'ty')))
        scene.state.apply_scan('obs2', _verdict({'a': MemberVerdict.RELEASED, 'y': MemberVerdict.CLEARED}), {})
        assert scene.state.alone_reason('a') == Alone(reason=AloneReason.RELEASED_TWICE, red_set=None)

    def test_lapsing_with_no_pending_conviction_is_refused(self, scene: Scene) -> None:
        with pytest.raises(BatchStateViolation, match='nobody'):
            scene.state.lapse_conviction('nobody', LapseReason.LEFT)

    @pytest.mark.parametrize('checkpoint_every', [2, 1000], ids=['checkpointed', 'tail_only'])
    def test_a_rebuild_replays_the_lapse(self, tmp_path: Path, checkpoint_every: int) -> None:
        first = _state(EventStore(tmp_path / 'events.db', 'run-a'), RecordingEscalations(),
                       checkpoint_every=checkpoint_every)
        _record_a_history(first)
        first.lapse_conviction('d', LapseReason.UNREADABLE)

        second = _state(EventStore(tmp_path / 'events.db', 'run-b'), RecordingEscalations())
        second.rebuild(set(_IDS))

        assert _answers(second) == _answers(first)
        assert second.pending_convictions() == {}


# ---------------------------------------------------------------------------
# Part D: a release the scan names uncounted (rotating-schedule PRD 6.12 row 2, task 12442)
# ---------------------------------------------------------------------------


def _release_a(state: BatchState, observation_id: str, *, uncounted: Collection[str]) -> None:
    state.begin_scan(_scan(observation_id, ('a', 'ta'), ('b', 'tb')))
    state.apply_scan(
        observation_id, _verdict({'a': MemberVerdict.RELEASED, 'b': MemberVerdict.CLEARED}), {}, uncounted=uncounted,
    )


class TestUncountedReleases:

    def test_two_uncounted_releases_leave_the_member_new_and_not_alone(self, scene: Scene) -> None:
        scene.state.clear('a', 'ta')

        _release_a(scene.state, 'obs1', uncounted={'a'})
        _release_a(scene.state, 'obs2', uncounted={'a'})

        assert scene.state.alone_reason('a') is None
        assert scene.state.kind('a', 'ta') is Kind.NEW
        assert not scene.state.in_scan('a')

    def test_an_uncounted_and_a_counted_release_leave_the_member_not_alone(self, scene: Scene) -> None:
        _release_a(scene.state, 'obs1', uncounted={'a'})
        _release_a(scene.state, 'obs2', uncounted=())

        assert scene.state.alone_reason('a') is None

    def test_two_counted_releases_still_send_the_member_alone(self, scene: Scene) -> None:
        _release_a(scene.state, 'obs1', uncounted=())
        _release_a(scene.state, 'obs2', uncounted=())

        assert scene.state.alone_reason('a') == Alone(reason=AloneReason.RELEASED_TWICE, red_set=None)

    def test_the_scan_applied_row_lists_the_uncounted_releases(self, scene: Scene) -> None:
        _release_a(scene.state, 'obs1', uncounted={'a'})

        assert scene.rows()[-1]['uncounted_releases'] == ['a']

    @pytest.mark.parametrize('checkpoint_every', [2, 1000], ids=['checkpointed', 'tail_only'])
    def test_a_rebuild_answers_as_the_live_state(self, tmp_path: Path, checkpoint_every: int) -> None:
        live = _state(EventStore(tmp_path / 'events.db', 'run-a'), RecordingEscalations(),
                      checkpoint_every=checkpoint_every)
        live.clear('a', 'ta')
        _release_a(live, 'obs1', uncounted={'a'})
        _release_a(live, 'obs2', uncounted=())

        rebuilt = _state(EventStore(tmp_path / 'events.db', 'run-b'), RecordingEscalations())
        rebuilt.rebuild(set(_IDS))

        assert rebuilt.alone_reason('a') is None
        assert _answers(rebuilt) == _answers(live)
        _release_a(rebuilt, 'obs3', uncounted=())
        assert rebuilt.alone_reason('a') == Alone(reason=AloneReason.RELEASED_TWICE, red_set=None)

    def test_a_row_written_before_the_key_existed_counts_its_release(self, tmp_path: Path) -> None:
        live = EventStore(tmp_path / 'live.db', 'run-a')
        _release_a(_state(live, RecordingEscalations()), 'obs1', uncounted={'a'})
        _release_a(_state(live, RecordingEscalations()), 'obs2', uncounted={'a'})
        planted = EventStore(tmp_path / 'events.db', 'run-a')
        for row in live.fetch_events_after([EventType.merge_batch_state], 0, 1000):
            older = {key: value for key, value in row['data'].items() if key != 'uncounted_releases'}
            planted.emit(EventType.merge_batch_state, data=older)

        rebuilt = _state(EventStore(tmp_path / 'events.db', 'run-b'), RecordingEscalations())
        report = rebuilt.rebuild({'a', 'b'})

        assert (report.ok, report.rows_skipped) == (True, 0)
        assert rebuilt.alone_reason('a') == Alone(reason=AloneReason.RELEASED_TWICE, red_set=None)

    @pytest.mark.parametrize('stray', ['c', 'b', 'nobody'], ids=['culprit', 'cleared', 'not_a_member'])
    def test_an_uncounted_id_the_scan_did_not_release_is_refused(self, scene: Scene, stray: str) -> None:
        scene.state.begin_scan(_scan('obs1', ('a', 'ta'), ('b', 'tb'), ('c', 'tc')))
        verdict = _verdict({'a': MemberVerdict.RELEASED, 'b': MemberVerdict.CLEARED, 'c': MemberVerdict.CULPRIT})

        with pytest.raises(BatchStateViolation, match=stray) as raised:
            scene.state.apply_scan('obs1', verdict, {'c': _EVIDENCE}, uncounted={'a', stray})

        assert raised.value.invariant == 'scan_applied'
        assert scene.state.in_scan('a')
