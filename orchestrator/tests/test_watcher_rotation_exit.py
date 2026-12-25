"""Tests for orchestrator/src/orchestrator/watcher_rotation_exit.py.

The pure contract between an escalation-watcher-auto rotation (the producer
of a structured ``{exit_reason, digest}`` payload) and the watcher
supervisor (which parses, corroborates and classifies it).
"""

from __future__ import annotations

import pytest
from escalation.models import Escalation

from orchestrator.watcher_rotation_exit import (
    WATCHER_EXIT_SCHEMA,
    DrainVerdict,
    RotationExit,
    WatcherExitReason,
    claimed_exit_reason,
    classify_rotation_exit,
    corroborate_drained_claim,
)


def _l1(esc_id: str) -> Escalation:
    return Escalation(
        id=esc_id,
        task_id='42',
        agent_role='steward',
        severity='blocking',
        category='infra_issue',
        summary='an L1',
        level=1,
    )


class TestWatcherExitSchema:
    def test_requires_exit_reason_and_digest(self):
        assert 'exit_reason' in WATCHER_EXIT_SCHEMA['required']
        assert 'digest' in WATCHER_EXIT_SCHEMA['required']

    def test_exit_reason_enum_is_derived_from_the_enum_in_order(self):
        prop = WATCHER_EXIT_SCHEMA['properties']['exit_reason']
        assert prop['enum'] == [r.value for r in WatcherExitReason]

    def test_digest_is_a_string(self):
        assert WATCHER_EXIT_SCHEMA['properties']['digest']['type'] == 'string'

    def test_no_additional_properties(self):
        assert WATCHER_EXIT_SCHEMA['additionalProperties'] is False


class TestClaimedExitReason:
    @pytest.mark.parametrize('reason', list(WatcherExitReason))
    def test_every_member_parses(self, reason):
        assert claimed_exit_reason({'exit_reason': reason.value, 'digest': ''}) is reason

    def test_drained_parses(self):
        assert (
            claimed_exit_reason({'exit_reason': 'drained', 'digest': ''})
            is WatcherExitReason.DRAINED
        )

    @pytest.mark.parametrize(
        'payload',
        [
            None,
            'drained',
            ['drained'],
            {'digest': 'no reason'},
            {'exit_reason': 'done', 'digest': ''},
            {'exit_reason': 'Drained', 'digest': ''},
            {'exit_reason': 1, 'digest': ''},
        ],
    )
    def test_unmarked_payloads_read_as_none(self, payload):
        assert claimed_exit_reason(payload) is None


class TestCorroborateDrainedClaim:
    @pytest.mark.parametrize(
        'claim', [None, *(r for r in WatcherExitReason if r is not WatcherExitReason.DRAINED)],
    )
    def test_non_drained_claims_are_not_examined(self, claim):
        for actionable in (None, (), (_l1('esc-42-1'),)):
            for at_launch in (None, frozenset(), frozenset({'esc-42-1'})):
                verdict = corroborate_drained_claim(
                    claim, actionable, actionable_at_launch=at_launch,
                )
                assert verdict.verdict is DrainVerdict.NOT_CLAIMED

    def test_empty_queue_agrees(self):
        verdict = corroborate_drained_claim(
            WatcherExitReason.DRAINED, (), actionable_at_launch={'esc-42-1'},
        )
        assert verdict.verdict is DrainVerdict.AGREED
        assert verdict.disputed_ids == ()

    def test_l1_actionable_at_launch_and_now_disputes(self):
        verdict = corroborate_drained_claim(
            WatcherExitReason.DRAINED, (_l1('esc-42-1'),), actionable_at_launch={'esc-42-1'},
        )
        assert verdict.verdict is DrainVerdict.DISPUTED
        assert verdict.disputed_ids == ('esc-42-1',)

    def test_only_l1s_not_actionable_at_launch_are_a_late_arrival(self):
        verdict = corroborate_drained_claim(
            WatcherExitReason.DRAINED,
            (_l1('esc-42-1'), _l1('esc-42-2')),
            actionable_at_launch={'esc-42-9'},
        )
        assert verdict.verdict is DrainVerdict.LATE_ARRIVAL
        assert verdict.disputed_ids == ()

    def test_pre_launch_filing_whose_ack_went_stale_after_launch_is_a_late_arrival(self):
        # esc-42-1 was filed long before launch, but its triage ack was current
        # then, so the launch read (and the rotation's first drain) skipped it.
        # Its ack crossing TRIAGE_ACK_STALENESS mid-rotation makes it actionable
        # now: that is not a claim the rotation could have contradicted.
        verdict = corroborate_drained_claim(
            WatcherExitReason.DRAINED, (_l1('esc-42-1'),), actionable_at_launch=frozenset(),
        )
        assert verdict.verdict is DrainVerdict.LATE_ARRIVAL

    def test_mixed_l1s_dispute_naming_only_the_ids_actionable_at_launch(self):
        verdict = corroborate_drained_claim(
            WatcherExitReason.DRAINED,
            (_l1('esc-42-1'), _l1('esc-42-2'), _l1('esc-42-3'), _l1('esc-42-4')),
            actionable_at_launch={'esc-42-2', 'esc-42-4', 'esc-42-7'},
        )
        assert verdict.verdict is DrainVerdict.DISPUTED
        assert verdict.disputed_ids == ('esc-42-2', 'esc-42-4')

    def test_unreadable_queue_is_unverifiable(self):
        verdict = corroborate_drained_claim(
            WatcherExitReason.DRAINED, None, actionable_at_launch={'esc-42-1'},
        )
        assert verdict.verdict is DrainVerdict.UNVERIFIABLE

    @pytest.mark.parametrize('actionable', [(), (_l1('esc-42-1'),)])
    def test_unread_launch_set_is_unverifiable(self, actionable):
        verdict = corroborate_drained_claim(
            WatcherExitReason.DRAINED, actionable, actionable_at_launch=None,
        )
        assert verdict.verdict is DrainVerdict.UNVERIFIABLE


_LAUNCH = frozenset({'esc-42-1'})
_NON_AGREED = [
    corroborate_drained_claim(None, None, actionable_at_launch=_LAUNCH),
    corroborate_drained_claim(
        WatcherExitReason.DRAINED, (_l1('esc-42-1'),), actionable_at_launch=_LAUNCH,
    ),
    corroborate_drained_claim(WatcherExitReason.DRAINED, None, actionable_at_launch=_LAUNCH),
]
_LATE = corroborate_drained_claim(
    WatcherExitReason.DRAINED, (_l1('esc-42-2'),), actionable_at_launch=_LAUNCH,
)
_AGREED = corroborate_drained_claim(WatcherExitReason.DRAINED, (), actionable_at_launch=_LAUNCH)
FLOOR = 120.0


class TestClassifyRotationExit:
    def test_the_fixtures_cover_every_verdict(self):
        assert {c.verdict for c in (_AGREED, _LATE, *_NON_AGREED)} == set(DrainVerdict)

    @pytest.mark.parametrize('corroboration', [_AGREED, _LATE, *_NON_AGREED])
    def test_unclean_is_unclean_whatever_the_claim(self, corroboration):
        for duration in (1.0, 500.0):
            assert classify_rotation_exit(
                clean=False, duration=duration, healthy_floor_secs=FLOOR,
                corroboration=corroboration,
            ) is RotationExit.UNCLEAN

    @pytest.mark.parametrize('duration', [1.0, FLOOR, 500.0])
    def test_agreed_clean_exit_is_drained_whatever_its_duration(self, duration):
        assert classify_rotation_exit(
            clean=True, duration=duration, healthy_floor_secs=FLOOR, corroboration=_AGREED,
        ) is RotationExit.DRAINED

    @pytest.mark.parametrize('duration', [1.0, FLOOR, 500.0])
    def test_late_arrival_clean_exit_is_its_own_arm_whatever_its_duration(self, duration):
        assert classify_rotation_exit(
            clean=True, duration=duration, healthy_floor_secs=FLOOR, corroboration=_LATE,
        ) is RotationExit.LATE_ARRIVAL

    @pytest.mark.parametrize('corroboration', _NON_AGREED)
    def test_other_clean_exits_split_on_duration(self, corroboration):
        assert classify_rotation_exit(
            clean=True, duration=FLOOR - 0.001, healthy_floor_secs=FLOOR,
            corroboration=corroboration,
        ) is RotationExit.DEGENERATE_CLEAN
        assert classify_rotation_exit(
            clean=True, duration=FLOOR, healthy_floor_secs=FLOOR,
            corroboration=corroboration,
        ) is RotationExit.HEALTHY_CLEAN
        assert classify_rotation_exit(
            clean=True, duration=500.0, healthy_floor_secs=FLOOR,
            corroboration=corroboration,
        ) is RotationExit.HEALTHY_CLEAN
