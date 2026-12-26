"""The deferral sweep: its pure decision table, and its passes against a real fused-memory."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

import pytest
from shared.process_identity import Liveness, ProcessIdentity
from shared.task_deferral import (
    CarriedByDeferral,
    DeferralKind,
    HeldBySessionDeferral,
    InvalidRecord,
    LapseCause,
    LegacyUnknownDeferral,
    PlanningDeferral,
    UntilConditionDeferral,
)

from orchestrator.deferral_sweep import Flip, Hold, Notify, SurfaceReason, decide

NOW = datetime(2026, 11, 1, 12, 0, tzinfo=UTC)
STAMPED = NOW - timedelta(hours=1)
HOLDER = ProcessIdentity(pid=4242, start_ticks=7, boot_id='0f1e2d3c-boot', host='fixture-host')
GRACE_SECS = 600


def _until(expires_at: datetime | None) -> UntilConditionDeferral:
    return UntilConditionDeferral(
        condition='the carrier lands', expires_at=expires_at, deferred_at=STAMPED, stamped_at=STAMPED,
    )


def _held() -> HeldBySessionDeferral:
    return HeldBySessionDeferral(
        holder=HOLDER, grace_secs=GRACE_SECS, deferred_at=STAMPED, stamped_at=STAMPED,
    )


_ONE_RECORD_PER_KIND = {
    DeferralKind.CARRIED_BY: CarriedByDeferral(carrier_task_id=7, deferred_at=STAMPED, stamped_at=STAMPED),
    DeferralKind.UNTIL_CONDITION: _until(None),
    DeferralKind.HELD_BY_SESSION: _held(),
    DeferralKind.PLANNING: PlanningDeferral(deferred_at=STAMPED, stamped_at=STAMPED),
    DeferralKind.LEGACY_UNKNOWN: LegacyUnknownDeferral(deferred_at=None, stamped_at=STAMPED),
}


def _decide(record, *, liveness=None, dead_since=None, merge_in_flight=False):
    return decide(record, NOW, liveness, dead_since, merge_in_flight)


class TestDecide:
    """plans/deferral-flip-condition-prd.md decision 7, as one pure table."""

    @pytest.mark.parametrize('kind', list(DeferralKind), ids=lambda k: k.value)
    def test_decide_is_total_over_every_kind(self, kind):
        assert isinstance(_decide(_ONE_RECORD_PER_KIND[kind]), Hold | Notify | Flip)

    @pytest.mark.parametrize(
        'expires_at', [NOW, NOW - timedelta(seconds=1)], ids=['at-now', 'past'],
    )
    def test_an_expired_until_condition_flips(self, expires_at):
        assert _decide(_until(expires_at)) == Flip(LapseCause.EXPIRED)

    @pytest.mark.parametrize(
        'expires_at', [NOW + timedelta(seconds=1), None], ids=['future', 'absent'],
    )
    def test_an_unexpired_until_condition_holds_quietly(self, expires_at):
        assert _decide(_until(expires_at)) == Hold()

    def test_a_holder_first_seen_dead_is_notified_with_its_release_time(self):
        decision = _decide(_held(), liveness=Liveness.DEAD, dead_since=None)
        assert decision == Notify(release_at=NOW + timedelta(seconds=GRACE_SECS))

    def test_a_holder_dead_within_its_grace_is_notified(self):
        dead_since = NOW - timedelta(seconds=GRACE_SECS - 1)
        decision = _decide(_held(), liveness=Liveness.DEAD, dead_since=dead_since)
        assert decision == Notify(release_at=dead_since + timedelta(seconds=GRACE_SECS))

    @pytest.mark.parametrize(
        ('merge_in_flight', 'expected'),
        [
            (False, Flip(LapseCause.HOLDER_LOST)),
            (True, Hold(surface=SurfaceReason.MERGE_IN_FLIGHT)),
            (None, Hold(surface=SurfaceReason.MERGE_UNREADABLE)),
        ],
        ids=['no-merge', 'merge-in-flight', 'merge-unreadable'],
    )
    def test_a_holder_dead_past_its_grace_flips_unless_the_merge_lane_holds_it(
        self, merge_in_flight, expected,
    ):
        dead_since = NOW - timedelta(seconds=GRACE_SECS)
        decision = _decide(
            _held(), liveness=Liveness.DEAD, dead_since=dead_since, merge_in_flight=merge_in_flight,
        )
        assert decision == expected

    def test_a_live_holder_holds_quietly_however_old_the_hold(self):
        record = _held().model_copy(update={'stamped_at': NOW - timedelta(days=7)})
        assert _decide(record, liveness=Liveness.ALIVE) == Hold()

    @pytest.mark.parametrize(
        ('liveness', 'surface'),
        [(None, SurfaceReason.LIVENESS_UNKNOWN), (Liveness.OTHER_HOST, SurfaceReason.OTHER_HOST)],
        ids=['unreadable', 'other-host'],
    )
    def test_a_holder_the_sweep_cannot_judge_is_surfaced(self, liveness, surface):
        assert _decide(_held(), liveness=liveness) == Hold(surface=surface)

    @pytest.mark.parametrize(
        'record', [None, InvalidRecord('kind: unknown')], ids=['unrecorded', 'invalid'],
    )
    def test_an_unrecorded_or_invalid_hold_is_surfaced(self, record):
        assert _decide(record) == Hold(surface=SurfaceReason.INVALID_RECORD)

    @pytest.mark.parametrize(
        'kind',
        [DeferralKind.CARRIED_BY, DeferralKind.PLANNING, DeferralKind.LEGACY_UNKNOWN],
        ids=lambda k: k.value,
    )
    def test_a_hold_the_sweep_never_ends_holds_quietly(self, kind):
        assert _decide(_ONE_RECORD_PER_KIND[kind]) == Hold()
