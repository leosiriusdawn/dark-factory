"""Which repo-relative test files a flake-ledger test id names (merge test schedule, leaf A3)."""

from __future__ import annotations

from orchestrator.merge_test_schedule.ledger_ids import LedgerIdIndex

_A = 'orchestrator/tests/test_a.py'
_B = 'orchestrator/tests/test_b.py'
_OTHER_A = 'escalation/tests/test_a.py'
_ROOT_A = 'tests/test_a.py'


class TestModuleQualifiedIds:
    def test_a_qualified_id_names_exactly_its_file(self):
        index = LedgerIdIndex([_A, _B, _OTHER_A])

        assert index.files_of('orchestrator::tests/test_a.py::t') == frozenset({_A})

    def test_a_qualified_id_names_nothing_when_its_file_is_not_indexed(self):
        index = LedgerIdIndex([_B, _OTHER_A])

        assert index.files_of('orchestrator::tests/test_a.py::t') == frozenset()

    def test_a_dot_or_empty_module_names_the_path_as_given(self):
        index = LedgerIdIndex([_ROOT_A, _A])

        assert index.files_of('.::tests/test_a.py::t') == frozenset({_ROOT_A})
        assert index.files_of('::tests/test_a.py::t') == frozenset({_ROOT_A})


class TestModuleRelativeIds:
    def test_a_unique_suffix_names_its_one_file(self):
        index = LedgerIdIndex([_A, _B])

        assert index.files_of('tests/test_a.py::t') == frozenset({_A})

    def test_an_ambiguous_suffix_names_every_candidate(self):
        index = LedgerIdIndex([_A, _B, _OTHER_A])

        assert index.files_of('tests/test_a.py::t') == frozenset({_A, _OTHER_A})

    def test_an_id_whose_file_matches_nothing_names_nothing(self):
        index = LedgerIdIndex([_A, _B])

        assert index.files_of('tests/test_missing.py::t') == frozenset()
        assert index.files_of('orchestrator::tests/test_missing.py::t') == frozenset()

    def test_a_parametrised_id_maps_like_its_plain_form(self):
        index = LedgerIdIndex([_A, _B, _OTHER_A])

        assert index.files_of('tests/test_a.py::t[x-1]') == index.files_of('tests/test_a.py::t')
        assert index.files_of('orchestrator::tests/test_a.py::t[x-1]') == frozenset({_A})

    def test_an_empty_index_names_nothing(self):
        assert LedgerIdIndex([]).files_of('tests/test_a.py::t') == frozenset()
