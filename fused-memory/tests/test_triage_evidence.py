"""The write-triage rollout vocabulary: phase edges, routing, and the frozen records' own guards."""

import hashlib
import itertools
from datetime import UTC, datetime, timedelta
from types import MappingProxyType

import pytest

from fused_memory.services.triage_evidence import (
    ROUTING_BUCKETS,
    TRIAL_PHASES,
    EpochState,
    EvaluatedTrial,
    FrozenReport,
    Phase,
    Receipt,
    ReceiptState,
    TransitionCause,
    TransitionRequest,
    TriageLimits,
    TrialEvidence,
    TrialKey,
    TrialOffer,
    TrialPair,
    TrialRecord,
    TrialState,
    WorkPriority,
    WorkState,
    may_record,
    may_transition,
    routing_bucket,
)

T0 = datetime(2026, 12, 19, 12, 0, tzinfo=UTC)
NOTE_PARENT = 'parent-note-7f3a distinctive earlier record text'
NOTE_CHILD = 'child-note-91c4 distinctive incoming note text'


def _digest(text: str) -> str:
    return hashlib.sha256(text.encode()).hexdigest()


def _pair() -> TrialPair:
    return TrialPair(
        parent_id='mem-parent-1',
        parent_sha256=_digest(NOTE_PARENT),
        child_sha256=_digest(NOTE_CHILD),
        parent_text=NOTE_PARENT,
        child_text=NOTE_CHILD,
    )


#: Every legal edge, written out here rather than read from the module under test.
EXPECTED_EDGES = frozenset({
    (Phase.OFF, Phase.BASELINE),
    (Phase.BASELINE, Phase.SHADOW),
    (Phase.SHADOW, Phase.CANARY),
    (Phase.CANARY, Phase.FULL),
    (Phase.BASELINE, Phase.STOPPED),
    (Phase.SHADOW, Phase.STOPPED),
    (Phase.CANARY, Phase.STOPPED),
    (Phase.FULL, Phase.STOPPED),
})


class TestPhaseEdges:
    @pytest.mark.parametrize(
        ('current', 'target'), list(itertools.product(Phase, Phase)),
        ids=lambda p: p.value,
    )
    def test_only_the_expected_edges_are_legal(self, current: Phase, target: Phase):
        assert may_transition(current, target) is ((current, target) in EXPECTED_EDGES)

    def test_stopped_is_latched(self):
        assert not any(may_transition(Phase.STOPPED, target) for target in Phase)

    def test_off_leads_only_to_baseline(self):
        assert [t for t in Phase if may_transition(Phase.OFF, t)] == [Phase.BASELINE]

    def test_trial_phases_are_the_live_ones(self):
        assert frozenset({Phase.BASELINE, Phase.SHADOW, Phase.CANARY, Phase.FULL}) == TRIAL_PHASES


#: The cause each move may be recorded with, written out here rather than read from the module under test.
EXPECTED_CAUSES = frozenset({
    (Phase.BASELINE, TransitionCause.ARMED),
    (Phase.SHADOW, TransitionCause.PROMOTED),
    (Phase.CANARY, TransitionCause.PROMOTED),
    (Phase.FULL, TransitionCause.PROMOTED),
    (Phase.STOPPED, TransitionCause.POLICY_STOP),
    (Phase.STOPPED, TransitionCause.OPERATOR_STOP),
})


class TestTransitionCauses:
    @pytest.mark.parametrize(
        ('target', 'cause'), list(itertools.product(Phase, TransitionCause)),
        ids=lambda member: member.value,
    )
    def test_only_a_cause_that_names_its_move_is_recorded(self, target: Phase, cause: TransitionCause):
        assert may_record(target, cause) is ((target, cause) in EXPECTED_CAUSES)

    @pytest.mark.parametrize(
        ('target', 'cause'),
        [(Phase.SHADOW, TransitionCause.POLICY_STOP), (Phase.STOPPED, TransitionCause.PROMOTED)],
        ids=['stop-cause-for-a-promotion', 'promotion-cause-for-a-stop'],
    )
    def test_a_request_whose_cause_contradicts_its_move_is_refused(
        self, target: Phase, cause: TransitionCause,
    ):
        with pytest.raises(ValueError) as caught:
            TransitionRequest(epoch_id='ep-1', expected_version=2, target=target, cause=cause, at=T0)

        assert cause.value in str(caught.value)
        assert target.value in str(caught.value)


class TestRouting:
    KEYS = tuple(f'write-key-{n:02d}' for n in range(20))

    def test_is_deterministic(self):
        for key in self.KEYS:
            assert routing_bucket('salt-a', key) == routing_bucket('salt-a', key)

    def test_stays_in_range(self):
        for key in self.KEYS:
            assert routing_bucket('salt-a', key) in range(ROUTING_BUCKETS)
        assert ROUTING_BUCKETS == 10_000

    def test_the_salt_moves_buckets(self):
        assert any(routing_bucket('salt-a', k) != routing_bucket('salt-b', k) for k in self.KEYS)

    def test_a_ten_percent_cut_is_about_ten_percent(self):
        keys = (f'synthetic-{n}' for n in range(10_000))
        share = sum(routing_bucket('fixed-salt', k) < 1_000 for k in keys) / 10_000

        assert 0.085 <= share <= 0.115

    def test_epoch_state_routes_with_its_own_salt(self):
        state = EpochState(
            epoch_id='ep-1',
            phase=Phase.CANARY,
            version=4,
            routing_salt='persisted-salt',
            policy_digest=_digest('policy'),
            release_id='rel-1',
            phase_started_at=T0,
            armed_at=T0,
        )
        for key in self.KEYS:
            assert state.bucket(key) == routing_bucket('persisted-salt', key)


class TestFrozenReport:
    @pytest.mark.parametrize('value', [3, 2.5, True, None])
    def test_accepts_numeric_values(self, value):
        report = FrozenReport(report_id='r-1', metrics={'w': value})

        assert report.metrics['w'] == value

    @pytest.mark.parametrize(
        'value',
        ['secret-metric-text-55aa', b'secret-metric-text-55aa', ['secret-metric-text-55aa'],
         {'k': 'secret-metric-text-55aa'}],
        ids=['str', 'bytes', 'list', 'dict'],
    )
    def test_rejects_text_without_echoing_it(self, value):
        with pytest.raises(ValueError) as caught:
            FrozenReport(report_id='r-1', metrics={'leaky_metric': value})

        message = str(caught.value)
        assert 'leaky_metric' in message
        assert type(value).__name__ in message
        assert 'secret-metric-text-55aa' not in message

    def test_metrics_are_read_only_and_copied(self):
        source = {'w': 1000, 'm': 500}
        report = FrozenReport(report_id='r-1', metrics=source)

        # A mapping proxy has no item assignment at all, so nothing can write through it.
        assert isinstance(report.metrics, MappingProxyType)
        assert not hasattr(report.metrics, '__setitem__')
        source['w'] = 7
        source['extra'] = 1

        assert dict(report.metrics) == {'w': 1000, 'm': 500}


class TestTrialPair:
    @pytest.mark.parametrize('field', ['parent_sha256', 'child_sha256'])
    @pytest.mark.parametrize(
        'bad', ['abc', _digest('x').upper(), _digest('x')[:-1] + 'g', _digest('x') + '0'],
        ids=['short', 'upper', 'non-hex', 'long'],
    )
    def test_rejects_a_malformed_digest(self, field: str, bad: str):
        kwargs = {
            'parent_id': 'mem-parent-1',
            'parent_sha256': _digest(NOTE_PARENT),
            'child_sha256': _digest(NOTE_CHILD),
            'parent_text': NOTE_PARENT,
            'child_text': NOTE_CHILD,
            field: bad,
        }
        with pytest.raises(ValueError) as caught:
            TrialPair(**kwargs)

        assert field in str(caught.value)

    def test_never_shows_its_texts(self):
        pair = _pair()

        for rendered in (repr(pair), str(pair)):
            assert NOTE_PARENT not in rendered
            assert NOTE_CHILD not in rendered
            assert pair.parent_sha256 in rendered


class TestReceiptAndOffer:
    def test_receipt_ids_are_a_tuple(self):
        receipt = Receipt(
            write_op_id='op-1', state=ReceiptState.DURABLE, stored_ids=('m-1',), at=T0,
        )

        assert receipt.stored_ids == ('m-1',)
        assert isinstance(receipt.stored_ids, tuple)

    def test_an_offer_carries_its_pair_unchanged(self):
        pair = _pair()
        offer = TrialOffer(
            epoch_id='ep-1', phase_version=2, write_key='wk-1', write_op_id='op-1',
            project_id='dark_factory', priority=WorkPriority.LIVE, at=T0, pair=pair,
        )

        assert offer.pair is pair
        assert NOTE_PARENT not in repr(offer)


class TestEvaluatedTrial:
    @staticmethod
    def _evidence() -> TrialEvidence:
        record = TrialRecord(
            key=TrialKey('wk-1', 1),
            epoch_id='ep-1',
            phase_version=2,
            write_op_id='op-1',
            project_id='dark_factory',
            bucket=17,
            priority=WorkPriority.LIVE,
            state=TrialState.SETTLED,
            work=WorkState.DONE,
            offered_at=T0,
            settled_at=T0 + timedelta(seconds=1),
            stored_id='m-1',
            parent_id='mem-parent-1',
            parent_sha256=_digest(NOTE_PARENT),
            child_sha256=_digest(NOTE_CHILD),
        )
        return TrialEvidence(record=record, measures=None, verdict=None)

    def test_a_trial_is_not_erased_unless_marked(self):
        assert EvaluatedTrial(evidence=self._evidence(), pair=_pair()).pair_erased is False
        assert EvaluatedTrial(evidence=self._evidence(), pair=None).pair_erased is False

    def test_an_erased_trial_carries_no_pair_text(self):
        with pytest.raises(ValueError, match='pair_erased'):
            EvaluatedTrial(evidence=self._evidence(), pair=_pair(), pair_erased=True)

        erased = EvaluatedTrial(evidence=self._evidence(), pair=None, pair_erased=True)

        assert erased.pair is None and erased.pair_erased


class TestTriageLimits:
    def test_defaults_are_the_prd_limits(self):
        limits = TriageLimits()

        assert limits.pending_capacity == 2000
        assert limits.pair_text_retention == timedelta(days=35)
        assert limits.receipt_hold == timedelta(hours=72)

    @pytest.mark.parametrize(
        ('field', 'bad'),
        [
            ('pending_capacity', 0),
            ('pending_capacity', -1),
            ('pair_text_retention', timedelta(0)),
            ('pair_text_retention', timedelta(seconds=-1)),
            ('receipt_hold', timedelta(0)),
        ],
    )
    def test_rejects_non_positive_limits(self, field: str, bad):
        with pytest.raises(ValueError) as caught:
            TriageLimits(**{field: bad})

        assert field in str(caught.value)
