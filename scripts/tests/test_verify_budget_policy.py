"""Tests for scripts/verify_budget_policy.py, the production home of the
verify-budget floor derivations, D17's refusal ceiling and the module-to-rule
routing the budget census reports.

The census_budget_floor cases moved here from
tests/scripts/test_module_verify_budgets.py::TestCensusBudgetFloor. The
census's own suite (tests/scripts/test_verify_budget_census.py) checks that
every citation here resolves to the live test-tree record it names.
"""
from __future__ import annotations

from pathlib import Path

import pytest
import verify_budget_policy
from verify_budget_policy import (
    CENSUS_FLOOR_REFUSAL_CEILING,
    D17_CENSUS_MODULES,
    GATE_WORST_HOME,
    PUBLISHER_WORST_NAME,
    RULED_CENSUS_HOME,
    SIBLING_PUBLISHERS,
    Citation,
    FloorRule,
    WorstSource,
    census_budget_floor,
    gate_floor_rule,
    min_budget,
)

# Enrolled because the path-resolution test below reads this checkout.
pytestmark = pytest.mark.whole_tree_guard

REPO_ROOT = Path(__file__).resolve().parents[2]


class TestCensusBudgetFloor:
    """`census_budget_floor`: ruling D17's ceil-to-100(1.5 * worst).

    A DIFFERENT trade from `min_budget`, not a weakening of it: D17 rejected
    the 2x multiple for the orchestrator module as a moving target against a
    still-growing unsharded suite, and replaced it with a tighter multiple over
    a SHORTER, regime-scoped window.
    """

    @pytest.mark.parametrize(
        ('worst', 'expected'),
        [
            # An already-round product must not round up a further 100.
            (4800.0, 7200),
            # The plan's worked example: 1.5 * 3753 = 5629.5 -> 5700.
            (3753.0, 5700),
            # The measured prevailing-regime max: 1.5 * 4626.17 = 6939.25 -> 7000.
            (4626.166946739017, 7000),
            # The retired-regime max, which is why the window is regime-scoped.
            (4991.13326132996, 7500),
            (0.0, 0),
            # Any positive fraction of a 100s block rounds UP to it.
            (0.1, 100),
            (66.66, 100),
            (66.67, 200),
        ],
    )
    def test_exact_values_across_the_rounding_boundaries(self, worst, expected):
        assert census_budget_floor(worst) == expected

    def test_the_return_type_is_int(self):
        """It is compared against a yaml-declared budget, so it must not be a
        float that prints as one thing and compares as another."""
        assert isinstance(census_budget_floor(3753.0), int)

    def test_it_rounds_up_where_min_budget_rounds_down(self):
        """The direction is load-bearing and opposite: a floor derived from a
        measured TAIL must not be truncated BELOW that tail."""
        assert census_budget_floor(66.67) == 200
        assert min_budget(66.67) == 100

    def test_it_never_returns_less_than_the_worst_run_it_derives_from(self):
        """The property that makes it a FLOOR: 1.5x, rounded up, always clears W."""
        for worst in (0.1, 22.49, 66.67, 233.5, 3753.0, 4626.17, 4991.13, 5288.0):
            assert census_budget_floor(worst) > worst

    def test_it_is_distinct_from_min_budget_in_multiple_and_direction(self):
        """A test asserting the two AGREE somewhere would let one silently
        become the other. This asserts they disagree on a live figure."""
        worst = 4626.166946739017

        assert census_budget_floor(worst) == 7000
        assert min_budget(worst) == 9200
        assert census_budget_floor(worst) != min_budget(worst)


class TestMinBudget:
    """`min_budget`: ~2x the worst run, rounded DOWN to 100s."""

    def test_a_measured_worst_run(self):
        assert min_budget(1695.0841336008161) == 3300

    def test_it_degenerates_to_zero_for_a_cheap_suite(self):
        assert min_budget(22.49) == 0

    def test_the_return_type_is_int(self):
        assert isinstance(min_budget(1695.08), int)


class TestGateFloorRule:
    """Which floor rule the budget guards hold a module to, and where W lives."""

    def test_a_ruled_module_is_held_to_the_d17_census_floor(self):
        rule = gate_floor_rule('orchestrator')

        assert rule.rule is FloorRule.D17_CENSUS
        assert rule.derive is census_budget_floor
        assert rule.refusal_ceiling == CENSUS_FLOOR_REFUSAL_CEILING
        assert rule.source is WorstSource.RULED_CENSUS
        assert rule.feeds == Citation(
            'tests/scripts/verify_budget_census_records.py', 'RULED_BUDGET_CENSUS', 'orchestrator',
        )

    @pytest.mark.parametrize('module', ['scripts', 'tests/scripts'])
    def test_a_sibling_publisher_is_held_to_min_budget_of_its_own_worst(self, module):
        rule = gate_floor_rule(module)

        assert rule.rule is FloorRule.MIN_BUDGET
        assert rule.derive is min_budget
        assert rule.refusal_ceiling is None
        assert rule.source is WorstSource.SIBLING_PUBLISHER
        assert rule.feeds == Citation(SIBLING_PUBLISHERS[module], 'MEASURED_SUITE_WORST_SECS', None)

    def test_any_other_module_is_held_to_min_budget_of_its_gate_table_row(self):
        rule = gate_floor_rule('fused-memory')

        assert rule.rule is FloorRule.MIN_BUDGET
        assert rule.derive is min_budget
        assert rule.refusal_ceiling is None
        assert rule.source is WorstSource.GATE_TABLE
        assert rule.feeds == Citation(
            'tests/scripts/test_module_verify_budgets.py',
            'MEASURED_MODULE_SUITE_WORST_SECS',
            'fused-memory',
        )

    def test_every_d17_module_routes_to_the_census_floor(self):
        assert D17_CENSUS_MODULES
        for module in D17_CENSUS_MODULES:
            assert gate_floor_rule(module).rule is FloorRule.D17_CENSUS

    def test_the_publisher_worst_name_is_what_the_sibling_arm_cites(self):
        assert gate_floor_rule('scripts').feeds.symbol == PUBLISHER_WORST_NAME


def test_every_path_the_policy_cites_names_a_file_in_this_checkout():
    """The policy cites test-tree files by repo-relative path; each must exist."""
    paths = [RULED_CENSUS_HOME[0], GATE_WORST_HOME[0], *SIBLING_PUBLISHERS.values()]
    for path in paths:
        assert (REPO_ROOT / path).is_file(), (
            f'verify_budget_policy cites {path!r}, which is not a file under {REPO_ROOT}'
        )


def test_the_policy_module_imports_no_test_tree_helper():
    """The point of the module: production code reads policy from scripts/."""
    source = Path(verify_budget_policy.__file__).read_text(encoding='utf-8')
    assert 'import module_budget_family' not in source
    assert 'from module_budget_family' not in source
