"""The starvation watchdog's predicate, as a known-answer table (task 3821).

Every gate needs the durable eligibility-age floor AND an in-candidacy stuck
signal, so a task that is merely old (backlog depth) never fires.
"""

from __future__ import annotations

import pytest
from shared.pin_vocab import OverrideSource
from shared.scheduler_overrides import OverrideRow

from orchestrator.config import StarvationWatchdogConfig
from orchestrator.pin_reservation import Blocker, BlockerKind
from orchestrator.starvation_watchdog import (
    STARVATION_WATCHDOG_MARKER,
    CandidateFacts,
    HaltedLaneWaiter,
    ParkBlock,
    PinOutcome,
    StarvationDisposition,
    StarvationGate,
    classify,
    escalation_text,
)

DAY = 86400.0
FLOOR = 259200.0
CFG = StarvationWatchdogConfig(
    skip_threshold=50, idle_secs=FLOOR, idle_only_secs=FLOOR,
    park_blocked_age_secs=14400.0,
)
HOLDER = Blocker(module='orchestrator/src/orchestrator/harness.py', owner='H', kind=BlockerKind.HELD)
WAITER = HaltedLaneWaiter(task_id='H', request_id='mr-h', lane='normal')


def _facts(
    *, age: float = 0.0, skips: int = 0, refusals: int = 0,
    park: ParkBlock | None = None, task_id: str = 'T',
    heal_blocked_by: tuple[HaltedLaneWaiter, ...] = (),
) -> CandidateFacts:
    return CandidateFacts(
        task_id=task_id, eligible_age_secs=age, skip_count=skips,
        lock_refusals=refusals, park_block=park, heal_blocked_by=heal_blocked_by,
    )


def _park(age: float) -> ParkBlock:
    return ParkBlock(blocking_holder='H', blocking_module='orchestrator/src/orchestrator', park_age_secs=age)


@pytest.mark.parametrize(('facts', 'expected'), [
    pytest.param(_facts(age=10 * DAY), None, id='backlog-alone-never-fires'),
    pytest.param(_facts(age=FLOOR - 1, skips=500, refusals=500), None, id='signal-below-age-floor'),
    pytest.param(_facts(age=FLOOR, skips=49, refusals=49), None, id='age-with-sub-threshold-signal'),
    pytest.param(_facts(age=FLOOR, skips=50), StarvationGate.DUAL, id='dual'),
    pytest.param(_facts(age=FLOOR, refusals=50), StarvationGate.LOCK_REFUSED, id='lock-refused'),
    pytest.param(_facts(age=FLOOR, skips=50, refusals=50), StarvationGate.DUAL, id='dual-before-lock-refused'),
    pytest.param(_facts(park=_park(14400.0)), StarvationGate.PARK_BLOCKED, id='park-blocked'),
    pytest.param(
        _facts(age=FLOOR, skips=50, refusals=50, park=_park(14399.0)), None,
        id='young-park-never-routes-to-a-pinning-gate',
    ),
    pytest.param(
        _facts(park=_park(0.0), heal_blocked_by=(WAITER,)),
        StarvationGate.HEAL_BLOCKED_BY_MERGE_WAITER, id='heal-blocked-at-once',
    ),
    pytest.param(
        _facts(park=_park(20000.0), heal_blocked_by=(WAITER,)),
        StarvationGate.HEAL_BLOCKED_BY_MERGE_WAITER,
        id='heal-blocked-precedes-park-blocked',
    ),
    pytest.param(_facts(park=_park(0.0)), None, id='young-park-without-waiter'),
    pytest.param(_facts(heal_blocked_by=(WAITER,)), None, id='waiter-without-park'),
])
def test_classify_known_answers(facts: CandidateFacts, expected: StarvationGate | None) -> None:
    assert classify(facts, CFG) is expected


def test_each_gate_has_its_own_age_floor() -> None:
    cfg = StarvationWatchdogConfig(skip_threshold=5, idle_secs=100.0, idle_only_secs=200.0)

    assert classify(_facts(age=150.0, skips=5), cfg) is StarvationGate.DUAL
    assert classify(_facts(age=150.0, refusals=5), cfg) is None
    assert classify(_facts(age=200.0, refusals=5), cfg) is StarvationGate.LOCK_REFUSED


def test_heal_gate_has_its_own_age_floor() -> None:
    cfg = StarvationWatchdogConfig(heal_blocked_by_merge_waiter_age_secs=600.0)

    assert classify(_facts(park=_park(599.0), heal_blocked_by=(WAITER,)), cfg) is None
    assert (
        classify(_facts(park=_park(600.0), heal_blocked_by=(WAITER,)), cfg)
        is StarvationGate.HEAL_BLOCKED_BY_MERGE_WAITER
    )


def test_the_non_pinning_gates_escalate_at_level_one() -> None:
    non_pinning = {gate for gate in StarvationGate if not gate.pins}

    assert non_pinning == {
        StarvationGate.PARK_BLOCKED, StarvationGate.HEAL_BLOCKED_BY_MERGE_WAITER,
    }
    assert {gate.escalation_level for gate in non_pinning} == {1}


def test_halted_lane_waiter_payload() -> None:
    assert WAITER.as_payload() == {'task_id': 'H', 'request_id': 'mr-h', 'lane': 'normal'}


class TestEscalationText:
    @pytest.mark.parametrize(('facts', 'gate'), [
        (_facts(age=FLOOR, skips=50), StarvationGate.DUAL),
        (_facts(age=FLOOR, refusals=50), StarvationGate.LOCK_REFUSED),
        (_facts(age=FLOOR, park=_park(20000.0)), StarvationGate.PARK_BLOCKED),
        (
            _facts(park=_park(0.0), heal_blocked_by=(WAITER,)),
            StarvationGate.HEAL_BLOCKED_BY_MERGE_WAITER,
        ),
    ])
    def test_summary_carries_marker_and_gate(
        self, facts: CandidateFacts, gate: StarvationGate,
    ) -> None:
        summary, detail = escalation_text(facts, gate, CFG, [HOLDER])

        assert summary.startswith(STARVATION_WATCHDOG_MARKER)
        assert gate.value in summary
        assert len(summary) <= 200
        assert 'T' in summary
        assert detail

    def test_pin_gate_text_names_the_first_blocker(self) -> None:
        summary, detail = escalation_text(
            _facts(age=FLOOR, refusals=50), StarvationGate.LOCK_REFUSED, CFG, [HOLDER],
        )
        assert 'H' in summary
        assert HOLDER.module in detail

    def test_park_blocked_text_names_holder_and_module(self) -> None:
        park = ParkBlock(blocking_holder='H42', blocking_module='escalation/src', park_age_secs=20000.0)
        summary, detail = escalation_text(
            _facts(age=FLOOR, park=park), StarvationGate.PARK_BLOCKED, CFG, [],
        )
        assert 'H42' in summary
        assert 'H42' in detail
        assert 'escalation/src' in detail



    def test_heal_blocked_text_names_every_waiter(self) -> None:
        second = HaltedLaneWaiter(task_id='H2', request_id='mr-h2', lane='normal')
        summary, detail = escalation_text(
            _facts(park=_park(0.0), heal_blocked_by=(WAITER, second)),
            StarvationGate.HEAL_BLOCKED_BY_MERGE_WAITER, CFG, [HOLDER],
        )

        assert summary == (
            f'{STARVATION_WATCHDOG_MARKER} [heal_blocked_by_merge_waiter]: task T '
            'main-health fix parked behind task H, whose merge request mr-h waits '
            'in halted lane normal'
        )
        for waiter in (WAITER, second):
            assert waiter.task_id in detail
            assert waiter.request_id in detail
            assert waiter.lane in detail


_STANDING_ROW_DISPOSITION = {
    OverrideSource.STARVATION_WATCHDOG: StarvationDisposition.AUTO_PINNED,
    OverrideSource.OPERATOR: StarvationDisposition.OPERATOR_OVERRIDE,
    OverrideSource.MAIN_HEALTH_FIX: StarvationDisposition.MAIN_HEALTH_FIX_PIN,
}


@pytest.mark.parametrize('source', list(OverrideSource))
def test_a_standing_row_is_reported_as_its_owners(source: OverrideSource) -> None:
    """Every OverrideSource has a rule: a new source with none fails here (task 12013)."""
    row = OverrideRow(
        boost_tier=None, pinned=True, pin_order=4, reserve_now=False,
        ttl_until=None, source=source,
    )

    outcome = PinOutcome.of_standing_row(row)

    assert outcome.disposition is _STANDING_ROW_DISPOSITION[source]
    assert outcome.pin_order == 4
    assert outcome.source is source
    assert outcome.auto_pinned is (source is OverrideSource.STARVATION_WATCHDOG)
