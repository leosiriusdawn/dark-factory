"""The merge lane's batch state: alone, cleared, releases, scans and their rows (task 11051).

plans/merge-pool-batches-prd.md 6.4 and 6.6, driven only through BatchState's
public API over a real EventStore.
"""
from __future__ import annotations

from collections.abc import Sequence
from pathlib import Path
from typing import Any

import pytest
from _merge_lane_fakes import RecordingEscalations
from shared.merge_evidence import (
    Check,
    CheckKind,
    Evidence,
    FailingChecks,
    NoEvidence,
    VerdictFacts,
)

from orchestrator.event_store import EventStore, EventType
from orchestrator.merge_evidence_config import MergeEvidenceConfig
from orchestrator.merge_lane.batch_state import (
    Alone,
    AloneReason,
    BatchState,
    BatchStateViolation,
    Conviction,
    Kind,
    MemberTip,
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


def _scan(observation_id: str, *pairs: tuple[str, str]) -> ScanInput:
    return ScanInput(
        observation_id=observation_id, root_commit='root', base_commit='root', tip_commit='tipsha',
        members=tuple(ScanMember(request_id=rid, tip=tip, own_tree=f'tree-{rid}') for rid, tip in pairs),
        checks=(_CHECK,), complete=True,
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
        assert not scene.state.cleared('x')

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
        scene.state.note_verdict(_members(('a', 'ta'), ('b', 'tb')), passed=False, facts=_RED, observation_id='obs1')

        assert scene.state.alone_reason('a') == Alone(reason=AloneReason.UNSCANNABLE, red_set='obs1')
        assert scene.state.alone_reason('b') == Alone(reason=AloneReason.UNSCANNABLE, red_set='obs1')

    @pytest.mark.parametrize('facts', [
        _none(NoEvidence.TIMED_OUT), _none(NoEvidence.INFRA), _none(NoEvidence.SKIPPED), None,
    ], ids=['timed_out', 'infra', 'skipped', 'no_facts'])
    def test_no_evidence_sends_every_member_alone_as_no_evidence(
        self, scene: Scene, facts: VerdictFacts | None,
    ) -> None:
        scene.state.note_verdict(_members(('a', 'ta'), ('b', 'tb')), passed=False, facts=facts, observation_id='obs1')

        assert scene.state.alone_reason('a') == Alone(reason=AloneReason.NO_EVIDENCE, red_set='obs1')
        assert scene.state.alone('b')

    @pytest.mark.parametrize('facts', [_PASS, _none(NoEvidence.TRIVIAL)], ids=['pass', 'trivial'])
    def test_a_pass_changes_nothing(self, scene: Scene, facts: VerdictFacts) -> None:
        scene.state.note_verdict(_members(('a', 'ta'), ('b', 'tb')), passed=True, facts=facts, observation_id='obs1')

        assert _alone_ids(scene.state, ['a', 'b']) == set()
        assert scene.rows() == []

    def test_a_single_member_never_takes_the_fallback(self, scene: Scene) -> None:
        scene.state.note_verdict(_members(('a', 'ta')), passed=False, facts=_RED, observation_id='obs1')

        assert not scene.state.alone('a')

    def test_no_observation_still_shares_one_red_set(self, scene: Scene) -> None:
        scene.state.note_verdict(_members(('a', 'ta'), ('b', 'tb')), passed=False, facts=_RED, observation_id=None)

        red_a = scene.state.alone_reason('a')
        red_b = scene.state.alone_reason('b')
        assert red_a is not None and red_b is not None
        assert red_a.red_set is not None and red_a.red_set == red_b.red_set


class TestClearedAndTheFallback:

    def test_cleared_holds_at_its_tip_only(self, scene: Scene) -> None:
        scene.state.clear('c', 'tipC')

        assert scene.state.kind('c', 'tipC') is Kind.CLEARED
        assert scene.state.kind('c', 'other') is Kind.NEW
        assert scene.state.cleared('c')

    def test_the_cleared_row_records_the_kind_it_had(self, scene: Scene) -> None:
        scene.state.clear('c', 'tipC')

        assert scene.rows() == [{'change': 'cleared', 'request_id': 'c', 'tip': 'tipC', 'kind': 'new'}]

    def test_new_members_go_alone_and_cleared_members_become_new(self, scene: Scene) -> None:
        scene.state.clear('d', 'td')
        scene.state.clear('e', 'te')

        scene.state.note_verdict(
            _members(('a', 'ta'), ('b', 'tb'), ('c', 'tc'), ('d', 'td'), ('e', 'te')),
            passed=False, facts=_RED, observation_id='obs1',
        )

        assert _alone_ids(scene.state, 'abcde') == {'a', 'b', 'c'}
        assert {scene.state.kind('d', 'td'), scene.state.kind('e', 'te')} == {Kind.NEW}
        uncleared = scene.rows()[-1]
        assert (uncleared['change'], sorted(uncleared['request_ids']), uncleared['red_set'], uncleared['scanning']) == (
            'uncleared', ['d', 'e'], 'obs1', False,
        )

    def test_a_member_cleared_at_another_tip_goes_alone(self, scene: Scene) -> None:
        scene.state.clear('b', 'old')

        scene.state.note_verdict(_members(('a', 'ta'), ('b', 'tb')), passed=False, facts=_RED, observation_id='obs1')

        assert scene.state.alone('b')


class TestOutcomes:

    def test_a_landing_is_recorded_with_the_kind_kept_by_forget(self, scene: Scene) -> None:
        scene.state.clear('c', 't')
        scene.state.note_verdict(_members(('c', 't')), passed=True, facts=_PASS, observation_id='obs1')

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
        scene.state.note_verdict(_members(('c', 't')), passed=True, facts=_PASS, observation_id='obs1')

        scene.state.note_outcome('c', landed=True)

        assert scene.rows()[-1] == {'change': 'landed', 'request_id': 'c', 'kind': 'cleared'}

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
        assert not scene.state.cleared('c')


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
