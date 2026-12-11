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

from orchestrator.merge_lane.batch_rule import (
    BatchRuleViolation,
    Caps,
    GoingCosts,
    RateCounts,
    Rates,
    RuleDidNotConverge,
    batch_cost,
    fallback_cost,
    going_costs,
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
        def flip(n: int, p: float, costs: GoingCosts) -> float:
            return n * (3.0 if costs.new < 1 else 0.1)

        with pytest.raises(RuleDidNotConverge) as raised:
            going_costs(_rates(0.5), caps=_CAPS, scanning=False, fallback=flip)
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
