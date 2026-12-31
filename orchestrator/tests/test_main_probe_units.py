"""Which red units a failing verify's test ids can and cannot explain, and whether main reproduces the rest (task 12046)."""

from __future__ import annotations

import dataclasses

import pytest

from orchestrator.main_probe_units import (
    IdCoverage,
    id_coverage,
    lint_type_reds,
    probeable,
    red_test_modules_only,
    reproduced_on_main,
)
from orchestrator.verify_categories import FailureCategory
from orchestrator.verify_evidence import (
    GLOBAL_MODULE,
    UnitFailure,
    UnitOutcome,
    UnitTier,
    VerifyUnit,
    module_leg_unit,
    per_test_unit_id,
)

LINT = UnitFailure(FailureCategory.LINT_ERROR, 'Found 1 error.')
TYPE = UnitFailure(FailureCategory.TYPE_ERROR, '1 error, 0 warnings, 0 informations')
TEST = UnitFailure(FailureCategory.UNKNOWN_TEST_FAILURE, 'FAILED a/tests/test_a.py::test_x')
MODULES = frozenset({'A', 'B'})


def red(module: str, leg: str, failure: UnitFailure | None) -> VerifyUnit:
    return module_leg_unit(module, leg, 1, failure=failure)


def green(module: str, leg: str) -> VerifyUnit:
    return module_leg_unit(module, leg, 0)


TREE_RED = VerifyUnit(unit='tree', tier=UnitTier.TREE, key=None, outcome=UnitOutcome.RAN_RED)
TEST_RED = VerifyUnit(
    unit=per_test_unit_id('A/tests/test_a.py::test_x'), tier=UnitTier.TEST, key=None, outcome=UnitOutcome.RAN_RED,
)


class TestLintTypeReds:
    def test_each_red_lint_and_type_leg_maps_to_its_failure(self):
        units = (red('A', 'lint', LINT), red('B', 'type', TYPE), green('A', 'test'))

        assert lint_type_reds(units, MODULES) == {'module:A:lint': LINT, 'module:B:type': TYPE}

    def test_green_legs_and_the_tree_unit_are_ignored(self):
        units = (red('A', 'type', TYPE), green('A', 'lint'), green('B', 'type'), TREE_RED)

        assert lint_type_reds(units, MODULES) == {'module:A:type': TYPE}

    def test_a_red_test_leg_alongside_is_not_a_lint_type_red(self):
        units = (red('A', 'test', TEST), red('A', 'lint', LINT))

        assert lint_type_reds(units, MODULES) == {'module:A:lint': LINT}

    def test_unrecorded_units_are_none(self):
        assert lint_type_reds(None, MODULES) is None

    def test_a_red_test_leg_alone_is_none(self):
        assert lint_type_reds((red('A', 'test', TEST), green('A', 'lint')), MODULES) is None

    def test_a_red_lint_leg_without_a_failure_is_none(self):
        assert lint_type_reds((red('A', 'lint', LINT), red('B', 'type', None)), MODULES) is None

    def test_a_red_leg_of_a_module_outside_the_candidates_is_none(self):
        assert lint_type_reds((red('A', 'lint', LINT), red('C', 'lint', LINT)), MODULES) is None

    def test_a_red_global_leg_is_none(self):
        units = (red(GLOBAL_MODULE, 'type', TYPE),)

        assert lint_type_reds(units, MODULES | {GLOBAL_MODULE}) is None


class TestRedTestModulesOnly:
    def test_one_red_test_leg_among_green_units(self):
        units = (red('A', 'test', TEST), green('A', 'lint'), green('A', 'type'), green('B', 'test'))

        assert red_test_modules_only(units) == {'A'}

    def test_two_red_test_legs(self):
        units = (red('A', 'test', TEST), red('B', 'test', None), green('C', 'test'))

        assert red_test_modules_only(units) == {'A', 'B'}

    def test_a_red_test_tier_unit_beside_its_modules_red_leg_changes_nothing(self):
        units = (red('A', 'test', TEST), TEST_RED)

        assert red_test_modules_only(units) == {'A'}

    @pytest.mark.parametrize('units', [
        pytest.param(None, id='unrecorded'),
        pytest.param((), id='nothing-ran'),
        pytest.param((green('A', 'test'), green('A', 'lint')), id='no-red'),
        pytest.param((red('A', 'test', TEST), red('A', 'lint', LINT)), id='lint-with-a-failure'),
        pytest.param((red('A', 'test', TEST), red('B', 'type', None)), id='type-without-a-failure'),
        pytest.param((red('A', 'lint', LINT),), id='lint-alone'),
        pytest.param((red(GLOBAL_MODULE, 'test', TEST),), id='global-test-leg'),
        pytest.param((red('A', 'test', TEST), red(GLOBAL_MODULE, 'test', TEST)), id='global-test-leg-beside-a-module'),
        pytest.param((red('A', 'test', TEST), TREE_RED), id='tree'),
        pytest.param((TEST_RED,), id='test-tier-alone'),
    ])
    def test_any_other_shape_is_none(self, units):
        assert red_test_modules_only(units) is None


class TestIdCoverage:
    @pytest.mark.parametrize('ids', [None, []])
    def test_no_red_test_leg_and_no_ids_is_nothing_to_explain(self, ids):
        units = (red('A', 'lint', LINT), green('A', 'test'))

        assert id_coverage(units, ids, frozenset()) is IdCoverage.NOTHING_TO_EXPLAIN

    def test_ids_covering_every_red_test_leg_explain_them(self):
        units = (red('A', 'test', TEST), red('A', 'lint', LINT))

        assert id_coverage(units, ['a::t'], frozenset({'A'})) is IdCoverage.EXPLAINED

    def test_a_red_test_leg_whose_module_holds_no_id_is_unexplained(self):
        units = (red('A', 'test', TEST), red('B', 'test', TEST), red('A', 'lint', LINT))

        assert id_coverage(units, ['a::t'], frozenset({'A'})) is IdCoverage.UNEXPLAINED

    def test_without_attribution_a_red_test_leg_is_unexplained(self):
        units = (red('A', 'test', TEST), red('A', 'lint', LINT))

        assert id_coverage(units, ['a::t'], None) is IdCoverage.UNEXPLAINED

    def test_a_red_global_test_leg_is_unexplained(self):
        units = (red(GLOBAL_MODULE, 'test', TEST), red('A', 'lint', LINT))

        assert id_coverage(units, ['a::t'], frozenset({'A', GLOBAL_MODULE})) is IdCoverage.UNEXPLAINED


class TestProbeable:
    def test_lint_and_type_failures_are_probeable(self):
        assert probeable({'module:A:lint': LINT, 'module:A:type': TYPE})

    def test_a_probe_skip_category_is_not(self):
        transient = UnitFailure(FailureCategory.ENV_TRANSIENT, 'venv half provisioned')

        assert not probeable({'module:A:lint': LINT, 'module:A:type': transient})


class TestReproducedOnMain:
    def test_every_unit_red_alike_on_main_is_reproduced(self):
        reds = {'module:A:lint': LINT, 'module:B:type': TYPE}

        assert reproduced_on_main(reds, (red('A', 'lint', LINT), red('B', 'type', TYPE)))

    def test_a_hint_differing_only_in_a_file_line_tail_still_matches(self):
        branch = UnitFailure(FailureCategory.LINT_ERROR, 'scripts/x.py:12:3 F401 unused import')
        main = UnitFailure(FailureCategory.LINT_ERROR, 'scripts/x.py:40:1 F401 unused import')

        assert reproduced_on_main({'module:A:lint': branch}, (red('A', 'lint', main),))

    def test_no_main_units_is_not_reproduced(self):
        assert not reproduced_on_main({'module:A:lint': LINT}, None)

    def test_a_unit_absent_on_main_is_not_reproduced(self):
        assert not reproduced_on_main({'module:A:lint': LINT}, (red('B', 'lint', LINT),))

    def test_a_unit_green_on_main_is_not_reproduced(self):
        assert not reproduced_on_main({'module:A:lint': LINT}, (green('A', 'lint'),))

    def test_a_main_red_without_a_failure_is_not_reproduced(self):
        assert not reproduced_on_main({'module:A:lint': LINT}, (red('A', 'lint', None),))

    def test_a_different_category_is_not_reproduced(self):
        main = dataclasses.replace(LINT, category=FailureCategory.ENV_TRANSIENT)

        assert not reproduced_on_main({'module:A:lint': LINT}, (red('A', 'lint', main),))

    def test_a_different_normalised_hint_is_not_reproduced(self):
        branch = UnitFailure(FailureCategory.TYPE_ERROR, '2 errors, 0 warnings, 0 informations')

        assert not reproduced_on_main({'module:A:type': branch}, (red('A', 'type', TYPE),))

    def test_one_unit_alike_and_another_green_on_main_is_not_reproduced(self):
        reds = {'module:A:lint': LINT, 'module:B:type': TYPE}

        assert not reproduced_on_main(reds, (red('A', 'lint', LINT), green('B', 'type')))
