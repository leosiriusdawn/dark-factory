"""Tests for orchestrator/src/orchestrator/watcher_rotation_exit.py.

The pure contract between an escalation-watcher-auto rotation (the producer
of a structured ``{exit_reason, digest}`` payload) and the watcher
supervisor (which parses, corroborates and classifies it).
"""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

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

LAUNCHED_AT = datetime(2026, 12, 19, 12, 0, 0, tzinfo=UTC)


def _l1(esc_id: str, *, timestamp: str) -> Escalation:
    return Escalation(
        id=esc_id,
        task_id='42',
        agent_role='steward',
        severity='blocking',
        category='infra_issue',
        summary='an L1',
        timestamp=timestamp,
        level=1,
    )


def _pre(esc_id: str) -> Escalation:
    return _l1(esc_id, timestamp=(LAUNCHED_AT - timedelta(minutes=5)).isoformat())


def _post(esc_id: str) -> Escalation:
    return _l1(esc_id, timestamp=(LAUNCHED_AT + timedelta(minutes=5)).isoformat())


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
        for actionable in (None, (), (_pre('esc-42-1'),)):
            verdict = corroborate_drained_claim(claim, actionable, launched_at=LAUNCHED_AT)
            assert verdict.verdict is DrainVerdict.NOT_CLAIMED

    def test_empty_queue_agrees(self):
        verdict = corroborate_drained_claim(
            WatcherExitReason.DRAINED, (), launched_at=LAUNCHED_AT,
        )
        assert verdict.verdict is DrainVerdict.AGREED
        assert verdict.disputed_ids == ()

    def test_pre_launch_l1_disputes(self):
        verdict = corroborate_drained_claim(
            WatcherExitReason.DRAINED, (_pre('esc-42-1'),), launched_at=LAUNCHED_AT,
        )
        assert verdict.verdict is DrainVerdict.DISPUTED
        assert verdict.disputed_ids == ('esc-42-1',)

    def test_only_post_launch_l1s_are_a_late_arrival(self):
        verdict = corroborate_drained_claim(
            WatcherExitReason.DRAINED,
            (_post('esc-42-1'), _post('esc-42-2')),
            launched_at=LAUNCHED_AT,
        )
        assert verdict.verdict is DrainVerdict.LATE_ARRIVAL
        assert verdict.disputed_ids == ()

    def test_mixed_l1s_dispute_naming_only_the_pre_launch_ids(self):
        verdict = corroborate_drained_claim(
            WatcherExitReason.DRAINED,
            (_post('esc-42-1'), _pre('esc-42-2'), _post('esc-42-3'), _pre('esc-42-4')),
            launched_at=LAUNCHED_AT,
        )
        assert verdict.verdict is DrainVerdict.DISPUTED
        assert verdict.disputed_ids == ('esc-42-2', 'esc-42-4')

    def test_unparseable_timestamp_counts_as_pre_launch(self):
        verdict = corroborate_drained_claim(
            WatcherExitReason.DRAINED,
            (_l1('esc-42-9', timestamp='not a time'),),
            launched_at=LAUNCHED_AT,
        )
        assert verdict.verdict is DrainVerdict.DISPUTED
        assert verdict.disputed_ids == ('esc-42-9',)

    def test_unreadable_queue_is_unverifiable(self):
        verdict = corroborate_drained_claim(
            WatcherExitReason.DRAINED, None, launched_at=LAUNCHED_AT,
        )
        assert verdict.verdict is DrainVerdict.UNVERIFIABLE


_NON_AGREED = [
    corroborate_drained_claim(None, None, launched_at=LAUNCHED_AT),
    corroborate_drained_claim(
        WatcherExitReason.DRAINED, (_post('esc-42-1'),), launched_at=LAUNCHED_AT,
    ),
    corroborate_drained_claim(
        WatcherExitReason.DRAINED, (_pre('esc-42-1'),), launched_at=LAUNCHED_AT,
    ),
    corroborate_drained_claim(WatcherExitReason.DRAINED, None, launched_at=LAUNCHED_AT),
]
_AGREED = corroborate_drained_claim(WatcherExitReason.DRAINED, (), launched_at=LAUNCHED_AT)
FLOOR = 120.0


class TestClassifyRotationExit:
    def test_the_non_agreed_fixtures_cover_every_other_verdict(self):
        assert {c.verdict for c in _NON_AGREED} == set(DrainVerdict) - {DrainVerdict.AGREED}

    @pytest.mark.parametrize('corroboration', [_AGREED, *_NON_AGREED])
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
