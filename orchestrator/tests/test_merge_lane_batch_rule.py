"""The batch rule of plans/merge-pool-batches-prd.md 6.5, checked against its reference computation.

The reference, plans/merge-pool-batches-prd.evidence/scripts/rulecheck/rule9.py.txt,
is loaded as it is tracked and compared over grids, so a reordered float
expression that would flip a plan shows here (B3).
"""
from __future__ import annotations

import itertools
import runpy
from pathlib import Path
from typing import Any

import pytest
from shared.merge_evidence import MergeEvidenceDecodeError

from orchestrator.merge_lane.batch_rule import (
    BatchRuleViolation,
    Candidate,
    Caps,
    GoingCosts,
    Kind,
    RateCounts,
    Rates,
    RuleDidNotConverge,
    RulePlan,
    batch_cost,
    fallback_cost,
    going_costs,
    plan_batch,
    plan_members,
    scanning,
)

_REFERENCE_PATH = (
    Path(__file__).resolve().parents[2]
    / 'plans/merge-pool-batches-prd.evidence/scripts/rulecheck/rule9.py.txt'
)
_START_R = 0.01
_START_U = 0.15
_CAPS = Caps(max_fresh=12, max_total=24)
_NO_COUNTS = RateCounts(defect_rate=0, cleared_defect_rate=0, unscannable_share=0, scan_tree_cost=0)


@pytest.fixture(scope='module')
def ref() -> dict[str, Any]:
    return runpy.run_path(str(_REFERENCE_PATH))


def _rates(q: float, r: float = _START_R, u: float = _START_U, tree_cost: float = 0.05) -> Rates:
    return Rates(
        defect_rate=q, cleared_defect_rate=r, unscannable_share=u,
        scan_tree_cost=tree_cost, n=_NO_COUNTS,
    )


class TestScanning:
    @pytest.mark.parametrize('tree_cost', [0.0, 0.4, 0.9, 5.0])
    def test_off_never_scans_and_on_always_does(self, tree_cost: float) -> None:
        rates = _rates(0.14, tree_cost=tree_cost)
        assert scanning('off', rates, max_tree_cost=0.4) is False
        assert scanning('on', rates, max_tree_cost=0.4) is True

    @pytest.mark.parametrize(('tree_cost', 'expected'), [(0.05, True), (0.4, True), (0.41, False), (2.0, False)])
    def test_auto_scans_while_a_tree_costs_at_most_the_max(self, tree_cost: float, expected: bool) -> None:
        assert scanning('auto', _rates(0.14, tree_cost=tree_cost), max_tree_cost=0.4) is expected


class TestFallbackCost:
    @pytest.mark.parametrize('p', [0.0, 0.01, 0.3, 0.99])
    def test_none_cost_nothing_and_one_costs_one_verify(self, p: float) -> None:
        costs = GoingCosts(new=0.4, cleared=0.1)
        assert fallback_cost(0, p, costs) == 0
        assert fallback_cost(1, p, costs) == 1

    @pytest.mark.parametrize('n', [2, 5, 12])
    def test_with_no_defect_every_member_costs_one(self, n: int) -> None:
        assert fallback_cost(n, 0.0, GoingCosts(new=0.4, cleared=0.1)) == n

    @pytest.mark.parametrize('a_new', [0.1, 0.5, 1.0])
    def test_equals_the_reference(self, ref: dict[str, Any], a_new: float) -> None:
        costs = GoingCosts(new=a_new, cleared=0.07)
        for n, p in itertools.product(range(13), (0.01, 0.05, 0.14, 0.3)):
            assert fallback_cost(n, p, costs) == pytest.approx(ref['fallback_cost'](n, p, a_new), rel=1e-12)


_COST_PAIRS = (GoingCosts(new=1.0, cleared=1.0), GoingCosts(new=0.31, cleared=0.06))


class TestBatchCost:
    @pytest.mark.parametrize('scan', [True, False])
    def test_one_member_costs_one_verify(self, scan: bool) -> None:
        costs = GoingCosts(new=0.3, cleared=0.05)
        assert batch_cost(1, 0, _rates(0.3), costs, scanning=scan) == 1
        assert batch_cost(0, 1, _rates(0.3), costs, scanning=scan) == 1

    @pytest.mark.parametrize('scan', [True, False])
    def test_no_defect_costs_one_verify(self, scan: bool) -> None:
        rates = _rates(0.0, r=0.0)
        assert batch_cost(12, 12, rates, GoingCosts(new=0.3, cleared=0.05), scanning=scan) == 1

    @pytest.mark.parametrize(
        ('q', 'r', 'u', 'scan'),
        [
            (q, r, u, scan)
            for q, r, u, scan in itertools.product(
                (0.03, 0.14, 0.4), (0.0, 0.01, 0.03), (0.0, 0.15, 1.0), (True, False),
            )
            if r <= q
        ],
    )
    def test_equals_the_reference(self, ref: dict[str, Any], q: float, r: float, u: float, scan: bool) -> None:
        rates = _rates(q, r=r, u=u)
        for costs in _COST_PAIRS:
            for f, c in itertools.product(range(13), range(25)):
                if f + c < 1:
                    continue
                expected = ref['batch_cost'](f, c, q, r, u, scan, costs.new, costs.cleared)
                assert batch_cost(f, c, rates, costs, scanning=scan) == pytest.approx(expected, rel=1e-12), (f, c)


def _ref_going(ref: dict[str, Any], q: float, r: float, u: float, scan: bool) -> GoingCosts:
    a_new, a_cleared, _ = ref['going_costs'](q, r, u, scan)
    return GoingCosts(new=a_new, cleared=a_cleared)


def _assert_same_going(got: GoingCosts, expected: GoingCosts) -> None:
    assert got.new == pytest.approx(expected.new, rel=1e-12)
    assert got.cleared == pytest.approx(expected.cleared, rel=1e-12)


def _flip(n: int, p: float, costs: GoingCosts) -> float:
    return n * (3.0 if costs.new < 1 else 0.1)


class TestGoingCosts:
    @pytest.mark.parametrize('scan', [True, False])
    @pytest.mark.parametrize('q', [0.03, 0.05, 0.08, 0.11, 0.14, 0.17, 0.20])
    def test_equals_the_reference_at_the_starting_rates(self, ref: dict[str, Any], q: float, scan: bool) -> None:
        got = going_costs(_rates(q), caps=_CAPS, scanning=scan)
        _assert_same_going(got, _ref_going(ref, q, _START_R, _START_U, scan))

    @pytest.mark.parametrize('scan', [True, False])
    @pytest.mark.parametrize(
        ('q', 'r', 'u'),
        [
            (q, r, u)
            for q, r, u in itertools.product((0.01, 0.08, 0.3, 0.5), (0.0, 0.005, 0.05), (0.0, 0.4, 1.0))
            if r <= q
        ],
    )
    def test_equals_the_reference_over_a_grid(
        self, ref: dict[str, Any], q: float, r: float, u: float, scan: bool,
    ) -> None:
        got = going_costs(_rates(q, r=r, u=u), caps=_CAPS, scanning=scan)
        _assert_same_going(got, _ref_going(ref, q, r, u, scan))

    def test_a_rule_that_does_not_settle_raises_naming_the_rates(self) -> None:
        with pytest.raises(RuleDidNotConverge) as raised:
            going_costs(_rates(0.5), caps=_CAPS, scanning=False, fallback=_flip)
        assert isinstance(raised.value, BatchRuleViolation)
        assert '0.5' in str(raised.value)


class TestRates:
    @pytest.mark.parametrize(
        ('field', 'value'),
        [
            ('defect_rate', 1.2),
            ('defect_rate', 1.0),
            ('defect_rate', -0.1),
            ('cleared_defect_rate', 1.2),
            ('unscannable_share', 1.5),
            ('scan_tree_cost', -0.5),
        ],
    )
    def test_refuses_an_out_of_range_rate_naming_it(self, field: str, value: float) -> None:
        values: dict[str, Any] = {
            'defect_rate': 0.14, 'cleared_defect_rate': 0.01,
            'unscannable_share': 0.15, 'scan_tree_cost': 0.05,
        }
        values[field] = value
        with pytest.raises(BatchRuleViolation) as raised:
            Rates(**values, n=_NO_COUNTS)
        assert field in str(raised.value)
        assert str(value) in str(raised.value)

    def test_refuses_a_negative_count(self) -> None:
        with pytest.raises(BatchRuleViolation, match='scan_tree_cost'):
            RateCounts(defect_rate=0, cleared_defect_rate=0, unscannable_share=0, scan_tree_cost=-1)

    def test_accepts_the_edges(self) -> None:
        rates = Rates(
            defect_rate=0.0, cleared_defect_rate=0.0, unscannable_share=1.0,
            scan_tree_cost=0.0, n=_NO_COUNTS,
        )
        assert rates.unscannable_share == 1.0

    def test_wire_form_holds_the_four_rates_and_their_counts(self) -> None:
        counts = RateCounts(defect_rate=50, cleared_defect_rate=30, unscannable_share=3, scan_tree_cost=20)
        rates = Rates(
            defect_rate=0.14, cleared_defect_rate=0.01, unscannable_share=0.15,
            scan_tree_cost=0.05, n=counts,
        )
        assert rates.to_wire() == {
            'defect_rate': 0.14,
            'cleared_defect_rate': 0.01,
            'unscannable_share': 0.15,
            'scan_tree_cost': 0.05,
            'n': {'defect_rate': 50, 'cleared_defect_rate': 30, 'unscannable_share': 3, 'scan_tree_cost': 20},
        }


class TestCaps:
    def test_refuses_a_cap_below_one(self) -> None:
        with pytest.raises(BatchRuleViolation, match='max_fresh'):
            Caps(max_fresh=0, max_total=24)


def _kinds(*spec: tuple[Kind, int]) -> list[Kind]:
    return [kind for kind, count in spec for _ in range(count)]


_NEW, _CLEARED = Kind.NEW, Kind.CLEARED


class TestPlanBatchB3:
    @pytest.mark.parametrize(
        ('scan', 'q', 'expected'),
        [(True, 0.14, (12, 0)), (True, 0.08, (12, 10)), (False, 0.05, (7, 0)), (False, 0.08, (5, 0)),
         (False, 0.14, (4, 0)), (False, 0.20, (3, 0))],
    )
    def test_a_new_front_over_twenty_new_and_ten_cleared(
        self, scan: bool, q: float, expected: tuple[int, int],
    ) -> None:
        plan = plan_batch(_NEW, _kinds((_NEW, 20), (_CLEARED, 10)), _rates(q), caps=_CAPS, scanning=scan)
        assert (plan.new, plan.cleared) == expected

    @pytest.mark.parametrize(
        ('scan', 'q', 'expected'),
        [(True, 0.14, (12, 11)), (True, 0.20, (0, 11)), (False, 0.05, (2, 11)), (False, 0.08, (0, 11))],
    )
    def test_a_cleared_front_over_ten_cleared_and_twenty_new(
        self, scan: bool, q: float, expected: tuple[int, int],
    ) -> None:
        plan = plan_batch(_CLEARED, _kinds((_CLEARED, 10), (_NEW, 20)), _rates(q), caps=_CAPS, scanning=scan)
        assert (plan.new, plan.cleared) == expected


_WAITING_MIXES: tuple[list[Kind], ...] = (
    [],
    [_NEW, _NEW, _CLEARED],
    _kinds((_NEW, 30)),
    _kinds((_CLEARED, 30)),
    [_NEW, _CLEARED] * 15,
    _kinds((_CLEARED, 5), (_NEW, 9)),
)


class TestPlanBatchEqualsTheReference:
    @pytest.mark.parametrize(
        ('q', 'r', 'u', 'scan'),
        [
            (q, r, u, scan)
            for q, r, u, scan in itertools.product((0.03, 0.11, 0.3), (0.001, 0.02), (0.15, 0.8), (True, False))
            if r <= q
        ],
    )
    def test_over_fronts_and_waiting_mixes(
        self, ref: dict[str, Any], q: float, r: float, u: float, scan: bool,
    ) -> None:
        rates = _rates(q, r=r, u=u)
        for front, waiting in itertools.product((_NEW, _CLEARED), _WAITING_MIXES):
            plan = plan_batch(front, waiting, rates, caps=_CAPS, scanning=scan)
            expected = ref['plan_batch'](front.value, [k.value for k in waiting], q, r, u, scan)
            assert (plan.new, plan.cleared) == expected, (front, waiting)

    @pytest.mark.parametrize('scan', [True, False])
    def test_under_small_caps(self, ref: dict[str, Any], scan: bool) -> None:
        caps = Caps(max_fresh=3, max_total=5)
        rates = _rates(0.08)
        for front, waiting in itertools.product((_NEW, _CLEARED), _WAITING_MIXES):
            plan = plan_batch(front, waiting, rates, caps=caps, scanning=scan)
            expected = ref['plan_batch'](
                front.value, [k.value for k in waiting], 0.08, _START_R, _START_U, scan, max_fresh=3, max_total=5,
            )
            assert (plan.new, plan.cleared) == expected, (front, waiting)


#: Task 10920's depth table, (min_pass_estimate, depth) rows: the shipped
#: merge_deep.depth_table until task 11055 removed it (plans/merge-lane-policy-prd.md
#: D7, amended 2026-11-19). B1 says the rule reproduces it when each member verifies alone.
_TASK_10920_DEPTH_TABLE = (
    (0.992, 12), (0.990, 11), (0.988, 10), (0.984, 9), (0.979, 8),
    (0.972, 7), (0.959, 6), (0.934, 5), (0.876, 4), (0.75, 3),
)


def _table_depth(pass_estimate: float) -> int:
    return next(depth for threshold, depth in _TASK_10920_DEPTH_TABLE if pass_estimate >= threshold)


class TestPlanBatchSpecialCases:
    def test_b1_each_member_alone_gives_the_depth_table(self) -> None:
        def alone(n: int, p: float, costs: GoingCosts) -> float:
            return float(n)

        thresholds = {threshold for threshold, _depth in _TASK_10920_DEPTH_TABLE}
        checked = 0
        for i in range(751, 996):
            pass_estimate = i / 1000
            if pass_estimate in thresholds:
                continue
            rates = _rates(1 - pass_estimate, r=0.0, u=1.0)
            plan = plan_batch(_NEW, _kinds((_NEW, 30)), rates, caps=_CAPS, scanning=False, fallback=alone)
            assert plan.new == _table_depth(pass_estimate), pass_estimate
            checked += 1
        assert checked == 236

    @pytest.mark.parametrize(
        ('waiting', 'caps', 'expected'),
        [
            (_kinds((_NEW, 5), (_CLEARED, 3)), Caps(max_fresh=4, max_total=4), (4, 0)),
            (_kinds((_NEW, 6)), Caps(max_fresh=4, max_total=4), (4, 0)),
            (_kinds((_NEW, 30)), _CAPS, (12, 0)),
        ],
    )
    def test_b2_no_defects_fill_the_caps(self, waiting: list[Kind], caps: Caps, expected: tuple[int, int]) -> None:
        for scan in (True, False):
            plan = plan_batch(_NEW, waiting, _rates(0.0, r=0.0), caps=caps, scanning=scan)
            assert (plan.new, plan.cleared) == expected

    @pytest.mark.parametrize(('front', 'scan'), itertools.product((_NEW, _CLEARED), (True, False)))
    def test_the_plan_carries_its_pass_chance_and_cost(self, front: Kind, scan: bool) -> None:
        rates = _rates(0.08, r=0.02)
        plan = plan_batch(front, [_NEW, _CLEARED] * 10, rates, caps=_CAPS, scanning=scan)
        assert plan.converged is True
        assert plan.pass_chance == pytest.approx((1 - 0.08) ** plan.new * (1 - 0.02) ** plan.cleared, rel=1e-12)
        costs = going_costs(rates, caps=_CAPS, scanning=scan)
        assert plan.cost == pytest.approx(batch_cost(plan.new, plan.cleared, rates, costs, scanning=scan), rel=1e-12)


class TestPlanBatchWhenTheRuleDoesNotSettle:
    def test_a_new_front_goes_alone(self) -> None:
        plan = plan_batch(_NEW, _kinds((_NEW, 10), (_CLEARED, 4)), _rates(0.5), caps=_CAPS, scanning=False, fallback=_flip)
        assert (plan.new, plan.cleared, plan.converged) == (1, 0, False)
        assert plan.pass_chance == pytest.approx(0.5)
        assert plan.cost == 1

    def test_a_cleared_front_goes_alone(self) -> None:
        plan = plan_batch(_CLEARED, _kinds((_NEW, 10)), _rates(0.5), caps=_CAPS, scanning=False, fallback=_flip)
        assert (plan.new, plan.cleared, plan.converged) == (0, 1, False)
        assert plan.pass_chance == pytest.approx(1 - _START_R)
        assert plan.cost == 1


def _ids(plan: RulePlan) -> list[str]:
    return [member.request_id for member in plan.members]


class TestPlanMembers:
    _WAITING = (
        Candidate('c1', _CLEARED), Candidate('n1', _NEW), Candidate('c2', _CLEARED), Candidate('n2', _NEW),
    )

    def test_the_front_kind_alone_joins_in_pool_order(self, ref: dict[str, Any]) -> None:
        rates = _rates(0.14)
        assert ref['plan_batch']('new', ['cleared', 'new', 'cleared', 'new'], 0.14, _START_R, _START_U, False) == (3, 0)
        plan = plan_members(Candidate('front', _NEW), self._WAITING, rates, caps=_CAPS, scanning=False)
        assert _ids(plan) == ['front', 'n1', 'n2']
        assert (plan.new, plan.cleared) == (3, 0)

    def test_both_kinds_keep_the_interleaved_pool_order(self, ref: dict[str, Any]) -> None:
        rates = _rates(0.14)
        assert ref['plan_batch']('new', ['cleared', 'new', 'cleared', 'new'], 0.14, _START_R, _START_U, True) == (3, 2)
        plan = plan_members(Candidate('front', _NEW), self._WAITING, rates, caps=_CAPS, scanning=True)
        assert _ids(plan) == ['front', 'c1', 'n1', 'c2', 'n2']

    def test_a_cleared_front_takes_the_first_of_each_kind(self, ref: dict[str, Any]) -> None:
        waiting = [
            Candidate('n1', _NEW), Candidate('c1', _CLEARED), Candidate('n2', _NEW),
            Candidate('c2', _CLEARED), Candidate('n3', _NEW), Candidate('c3', _CLEARED),
        ]
        expected = ref['plan_batch'](
            'cleared', [c.kind.value for c in waiting], 0.14, _START_R, _START_U, False,
        )
        assert expected == (1, 4)
        plan = plan_members(Candidate('front', _CLEARED), waiting, _rates(0.14), caps=_CAPS, scanning=False)
        assert _ids(plan) == ['front', 'n1', 'c1', 'c2', 'c3']

    def test_wire_form(self) -> None:
        rates = _rates(0.14)
        plan = plan_members(Candidate('front', _NEW), self._WAITING, rates, caps=_CAPS, scanning=False)
        assert plan.to_wire() == {
            'members': [
                {'request_id': 'front', 'kind': 'new'},
                {'request_id': 'n1', 'kind': 'new'},
                {'request_id': 'n2', 'kind': 'new'},
            ],
            'pass_chance': plan.pass_chance,
            'cost': plan.cost,
            'converged': True,
            'scanning': False,
            'rates': rates.to_wire(),
        }
        assert plan.pass_chance == pytest.approx(0.86 ** 3)


class TestRulePlanWire:
    _COUNTS = RateCounts(defect_rate=50, cleared_defect_rate=30, unscannable_share=3, scan_tree_cost=20)

    def _plan(self) -> RulePlan:
        rates = Rates(
            defect_rate=0.14, cleared_defect_rate=0.01, unscannable_share=0.15,
            scan_tree_cost=0.05, n=self._COUNTS,
        )
        waiting = (Candidate('c1', _CLEARED), Candidate('n1', _NEW), Candidate('c2', _CLEARED))
        return plan_members(Candidate('front', _NEW), waiting, rates, caps=_CAPS, scanning=True)

    def test_a_plan_decodes_from_its_own_wire_form(self) -> None:
        plan = self._plan()
        assert {member.kind for member in plan.members} == {_NEW, _CLEARED}
        assert RulePlan.from_wire(plan.to_wire(), 'rule_plan') == plan

    def test_an_unknown_member_kind_is_refused_by_its_path(self) -> None:
        wire = self._plan().to_wire()
        wire['members'] = [{'request_id': 'front', 'kind': 'stale'}]
        with pytest.raises(MergeEvidenceDecodeError) as raised:
            RulePlan.from_wire(wire, 'rule_plan')
        assert raised.value.field == 'rule_plan.members[0].kind'

    def test_missing_rates_are_refused_by_their_path(self) -> None:
        wire = self._plan().to_wire()
        del wire['rates']
        with pytest.raises(MergeEvidenceDecodeError) as raised:
            RulePlan.from_wire(wire, 'rule_plan')
        assert raised.value.field == 'rule_plan.rates'

    def test_an_out_of_range_rate_is_refused_not_built(self) -> None:
        wire = self._plan().to_wire()
        rates = dict(self._plan().rates.to_wire())
        rates['defect_rate'] = 1.5
        wire['rates'] = rates
        with pytest.raises(MergeEvidenceDecodeError) as raised:
            RulePlan.from_wire(wire, 'rule_plan')
        assert raised.value.field == 'rule_plan.rates'
        assert 'defect_rate=1.5' in str(raised.value)
