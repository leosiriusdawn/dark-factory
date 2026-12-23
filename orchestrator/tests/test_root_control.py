"""The root control's check mapping and its control run (plans/rotating-merge-test-schedule-prd.md §6.6)."""
from __future__ import annotations

import dataclasses

import pytest
from shared.merge_evidence import Check, CheckKind

from orchestrator.merge_lane.root_control import (
    FileCheck,
    FileCheckViolation,
    file_checks_of,
    red_test_modules,
)
from orchestrator.verify_evidence import UnitOutcome, UnitTier, VerifyUnit, module_leg_name


def _test(test_id: str) -> Check:
    return Check(CheckKind.TEST, None, test_id)


def _unit(module: str, leg: str, outcome: UnitOutcome) -> VerifyUnit:
    return VerifyUnit(unit=module_leg_name(module, leg), tier=UnitTier.MODULE, key=None, outcome=outcome)


class TestFileCheck:
    def test_a_module_file_names_its_module_and_its_root_qualified_run_check(self):
        check = FileCheck(_test('tests/test_x.py::T::t'), 'pkg/tests/test_x.py')

        assert check.module == 'pkg'
        assert check.run_check == _test('pkg/tests/test_x.py::T::t')

    def test_a_root_file_has_no_module_and_runs_its_own_id(self):
        check = FileCheck(_test('tests/test_x.py::t'), 'tests/test_x.py')

        assert check.module is None
        assert check.run_check == _test('tests/test_x.py::t')

    def test_a_lint_check_is_refused_naming_both_values(self):
        lint = Check(CheckKind.LINT, 'pkg', None)

        with pytest.raises(FileCheckViolation) as err:
            FileCheck(lint, 'pkg/tests/test_x.py')
        assert 'pkg/tests/test_x.py' in str(err.value)
        assert 'lint' in str(err.value)

    @pytest.mark.parametrize('file', ['pkg/tests/test_y.py', 'pkg/xtests/test_x.py', 'test_x.py'])
    def test_a_file_not_ending_in_the_ids_file_is_refused_naming_both(self, file):
        with pytest.raises(FileCheckViolation) as err:
            FileCheck(_test('tests/test_x.py::t'), file)
        assert file in str(err.value)
        assert 'tests/test_x.py::t' in str(err.value)

    def test_it_is_frozen_and_hashable(self):
        check = FileCheck(_test('tests/test_x.py::t'), 'pkg/tests/test_x.py')

        with pytest.raises(dataclasses.FrozenInstanceError):
            check.file = 'other'  # type: ignore[misc]
        assert {check, FileCheck(_test('tests/test_x.py::t'), 'pkg/tests/test_x.py')} == {check}


class TestFileChecksOf:
    def test_a_module_relative_id_with_one_red_module_maps_under_it(self):
        assert file_checks_of([_test('tests/test_x.py::t')], frozenset({'pkg'})) == (
            FileCheck(_test('tests/test_x.py::t'), 'pkg/tests/test_x.py'),
        )

    def test_a_root_qualified_id_maps_to_its_deepest_red_module_and_strips_the_prefix(self):
        mapped = file_checks_of([_test('pkg/sub/tests/test_x.py::t')], frozenset({'pkg', 'pkg/sub', 'lib'}))

        assert mapped == (FileCheck(_test('tests/test_x.py::t'), 'pkg/sub/tests/test_x.py'),)
        assert mapped[0].module == 'pkg/sub'

    def test_a_module_relative_id_with_two_red_modules_is_unmappable(self):
        assert file_checks_of([_test('tests/test_x.py::t')], frozenset({'pkg', 'lib'})) is None

    def test_a_module_relative_id_with_no_red_module_is_unmappable(self):
        assert file_checks_of([_test('tests/test_x.py::t')], frozenset()) is None

    def test_one_unmappable_check_makes_the_whole_red_unmappable(self):
        checks = [_test('pkg/tests/test_a.py::t'), _test('tests/test_b.py::t')]

        assert file_checks_of(checks, frozenset({'pkg', 'lib'})) is None

    def test_a_lint_check_is_unmappable(self):
        assert file_checks_of([Check(CheckKind.LINT, 'pkg', None)], frozenset({'pkg'})) is None


class TestRedTestModules:
    def test_only_modules_whose_test_leg_ran_red(self):
        units = [
            _unit('pkg', 'test', UnitOutcome.RAN_RED),
            _unit('lib', 'test', UnitOutcome.RAN_GREEN),
            _unit('tools', 'lint', UnitOutcome.RAN_RED),
            _unit('more', 'test', UnitOutcome.CACHE_HIT),
            VerifyUnit(unit='test:pkg/tests/test_x.py::t', tier=UnitTier.TEST, key=None, outcome=UnitOutcome.RAN_RED),
        ]

        assert red_test_modules(units) == frozenset({'pkg'})

    def test_no_units_give_no_modules(self):
        assert red_test_modules(()) == frozenset()
