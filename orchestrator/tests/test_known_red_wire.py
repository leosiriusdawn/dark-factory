"""The known-red cover's wire type: what crosses to a runner and back (task 12439).

Contract: plans/rotating-merge-test-schedule-prd.md §6.7 and §6.13 (K2, K4). The book's own
Cover stays in merge_lane; a runner sees only ``WireCover`` and answers with
``VerifyResult.over_known_red``.
"""
from __future__ import annotations

from orchestrator.known_red_wire import (
    CoveredCheck,
    WireCover,
    covered_checks_field,
    covered_from_wire,
    not_passed_over,
)
from orchestrator.remote_gate import wire_classes
from orchestrator.verify import VerifyResult
from orchestrator.verify_runner import result_from_dict, result_to_dict

T = CoveredCheck(module='orchestrator', test_id='tests/test_t.py::test_t', file='orchestrator/tests/test_t.py')
ROOT_T = CoveredCheck(module=None, test_id='tests/test_r.py::test_r', file='tests/test_r.py')


def _green(**fields) -> VerifyResult:
    return VerifyResult(passed=True, test_output='', lint_output='', type_output='', summary='ok', **fields)


def test_a_wire_cover_round_trips_through_its_dict():
    cover = WireCover(root_sha='a' * 40, checks=(T, ROOT_T))

    assert WireCover.from_dict(cover.to_dict()) == cover


def test_covered_from_wire_takes_dicts_or_instances():
    assert covered_from_wire([{'module': 'orchestrator', 'test_id': T.test_id, 'file': T.file}, ROOT_T]) == (T, ROOT_T)


def test_over_known_red_round_trips_through_the_result_codec_as_covered_checks():
    shipped = result_from_dict(result_to_dict(_green(over_known_red=(T,))))

    assert shipped.over_known_red == (T,)
    assert all(isinstance(check, CoveredCheck) for check in shipped.over_known_red)


def test_a_result_without_a_cover_ships_an_empty_over_known_red():
    assert result_from_dict(result_to_dict(_green())).over_known_red == ()


def test_the_cover_types_are_wire_classes():
    assert {CoveredCheck, WireCover} <= set(wire_classes())


def test_the_covered_checks_field_is_bounded_with_an_overflow_count():
    checks = tuple(
        CoveredCheck(module=None, test_id=f'tests/test_{n}.py::test_x', file=f'tests/test_{n}.py') for n in range(23)
    )

    field = covered_checks_field(checks, cap=20)

    assert len(field['checks']) == 20
    assert field['checks'][0] == {'file': 'tests/test_0.py', 'test_id': 'tests/test_0.py::test_x'}
    assert field['overflow'] == 3
    assert covered_checks_field((), cap=20) == {'checks': [], 'overflow': 0}


def test_not_passed_over_drops_both_printed_spellings_of_each_check():
    ids = ['tests/test_t.py::test_t', 'tests/test_v.py::test_v', 'orchestrator/tests/test_t.py::test_t', 'z::z']

    assert not_passed_over(ids, (T,)) == ['tests/test_v.py::test_v', 'z::z']


def test_not_passed_over_without_checks_returns_the_input_as_a_list():
    ids = ('tests/test_v.py::test_v', 'tests/test_t.py::test_t')

    assert not_passed_over(ids, ()) == list(ids)


def test_a_root_module_check_has_only_its_own_id_as_a_spelling():
    assert ROOT_T.node_ids == frozenset({ROOT_T.test_id})
    assert T.node_ids == frozenset({T.test_id, f'orchestrator/{T.test_id}'})
