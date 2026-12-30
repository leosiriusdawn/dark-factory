"""The flake ledger's open debt matched to test units (units/flake_debt.py, R5): every ambiguity
resolves toward "in debt", because a false positive costs one replay and a false negative replays
a flaky test."""
from __future__ import annotations

from collections.abc import Iterable

import pytest

from orchestrator.flake_ledger import DebtRow
from orchestrator.verify_cache.units import documents as docs
from orchestrator.verify_cache.units import flake_debt

RUST, INFRA, GUI = docs.TestUnitClass.RUST, docs.TestUnitClass.INFRA, docs.TestUnitClass.GUI

_READS = 'fixture-core::reads_data@debug$reads_greeting'
_READS_RELEASE = 'fixture-core::reads_data@release$reads_greeting'
_LIB_ADDS = 'fixture-core@debug$tests::adds'
_BIN_RUNS = 'fixture-core::bin/fixture@debug$runs'
_INFRA_FOO = 'tests/infra/foo.sh'
_INFRA_FOO_BAK = 'tests/infra/foo.sh.bak'
_GUI_ONE = 'gui-e2e'
_GUI_TWO = 'gui-visual'

_RECORDED: tuple[tuple[docs.TestUnitClass, str], ...] = (
    (RUST, _READS), (RUST, _READS_RELEASE), (RUST, _LIB_ADDS), (RUST, _BIN_RUNS),
    (INFRA, _INFRA_FOO), (INFRA, _INFRA_FOO_BAK), (GUI, _GUI_ONE), (GUI, _GUI_TWO),
)


def _debt(*test_ids: str) -> list[DebtRow]:
    return [
        DebtRow(
            test_id=test_id, project_id='fixture', opened_at='2026-12-20T00:00:00+00:00', resolved_at=None,
            owner_task_id=None, open_count=1, prior_resolved_at=None, prior_resolving_commit=None,
            last_occurrence_at='2026-12-26T00:00:00+00:00',
        )
        for test_id in test_ids
    ]


def _in_debt(*test_ids: str, recorded: Iterable[tuple[docs.TestUnitClass, str]] = _RECORDED) -> frozenset[str]:
    matched = flake_debt.units_in_debt(_debt(*test_ids), recorded)
    assert matched.readable
    return matched.units


def test_an_unreadable_ledger_is_unreadable_debt() -> None:
    assert flake_debt.units_in_debt(None, _RECORDED) == docs.FlakeDebt(readable=False, units=frozenset())


def test_an_empty_ledger_is_readable_with_no_unit_in_debt() -> None:
    assert flake_debt.units_in_debt([], _RECORDED) == docs.FlakeDebt(readable=True, units=frozenset())


class TestRust:
    def test_the_target_and_test_put_the_unit_in_debt_in_every_pass(self) -> None:
        assert _in_debt('reads_data::reads_greeting') == {_READS, _READS_RELEASE}

    @pytest.mark.parametrize('test_id', ['fixture_core::tests::adds', 'fixture-core::tests::adds'])
    def test_the_package_or_its_crate_name_puts_a_lib_unit_in_debt(self, test_id: str) -> None:
        assert _in_debt(test_id) == {_LIB_ADDS}

    def test_a_kind_prefix_in_the_binary_id_is_dropped(self) -> None:
        assert _in_debt('fixture::runs') == {_BIN_RUNS}

    def test_another_test_of_the_same_target_puts_nothing_in_debt(self) -> None:
        assert _in_debt('reads_data::reads_farewell') == frozenset()

    @pytest.mark.defect('review:15449:73af17cb99cc')
    @pytest.mark.parametrize('test_id', [
        'reads_greeting (debug profile)', 'reads_data::reads_greeting (debug profile)', 'reads_greeting',
    ])
    def test_the_offline_lanes_spellings_put_the_unit_in_debt_in_every_pass(self, test_id: str) -> None:
        assert _in_debt(test_id) == {_READS, _READS_RELEASE}


class TestInfra:
    def test_the_scripts_file_name_puts_it_in_debt(self) -> None:
        assert _in_debt('foo.sh') == {_INFRA_FOO}

    def test_a_name_that_only_starts_the_same_does_not(self) -> None:
        assert _INFRA_FOO_BAK not in _in_debt('foo.sh')


class TestGui:
    @pytest.mark.parametrize('test_id', ['gui/tests/app.spec.ts::opens a file', 'app.spec.ts › opens'])
    def test_a_gui_shaped_id_puts_every_recorded_gui_unit_in_debt(self, test_id: str) -> None:
        assert {_GUI_ONE, _GUI_TWO} <= _in_debt(test_id)

    @pytest.mark.parametrize('test_id', ['reads_data::reads_greeting', 'a/b.py::test_x', 'foo.sh', 'run_all'])
    def test_a_rust_pytest_or_bare_script_id_puts_no_gui_unit_in_debt(self, test_id: str) -> None:
        assert not {_GUI_ONE, _GUI_TWO} & _in_debt(test_id)

    def test_a_gui_shaped_id_with_no_recorded_gui_unit_adds_nothing(self) -> None:
        assert _in_debt('app.spec.ts › opens', recorded=[(RUST, _READS)]) == frozenset()


def test_a_debt_id_matching_no_recorded_unit_adds_nothing() -> None:
    assert _in_debt('elsewhere::not_a_unit_here', 'other.sh') == frozenset()


def test_only_recorded_units_are_matched() -> None:
    assert _in_debt('reads_data::reads_greeting', 'foo.sh', recorded=[(INFRA, _INFRA_FOO)]) == {_INFRA_FOO}
