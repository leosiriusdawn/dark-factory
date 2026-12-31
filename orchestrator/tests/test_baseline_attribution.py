"""When a gate pass at main's tip clears a red without a probe, and which cleared reds are audited (task 15697)."""

from __future__ import annotations

import pytest

from orchestrator.baseline_attribution import GatePass, skip_is_audited

A = frozenset({'A'})
RED_ID = 'A/tests/test_a.py::test_x'


def gate_pass(
    *skipped: str, failing: dict[str, list[str]] | None = None,
) -> GatePass:
    passed = GatePass.of(skipped, failing or {'A': [], 'B': []})
    assert passed is not None
    return passed


class TestOf:
    def test_no_skip_evidence_is_no_gate_pass(self):
        assert GatePass.of(None, {'A': []}) is None

    def test_no_module_attribution_is_no_gate_pass(self):
        assert GatePass.of([], None) is None

    def test_an_attribution_naming_no_module_is_no_gate_pass(self):
        assert GatePass.of([], {}) is None

    def test_it_holds_the_modules_that_reported_and_every_id_not_seen_only_green(self):
        passed = GatePass.of(
            ['tests.test_s::test_skipped'],
            {'A': ['tests.test_a::test_retried'], 'B': []},
        )

        assert passed == GatePass(
            modules=frozenset({'A', 'B'}),
            unproven=frozenset({'tests.test_s::test_skipped', 'tests.test_a::test_retried'}),
        )


class TestClears:
    @pytest.mark.parametrize('node_id', [
        RED_ID,
        'A/tests/test_a.py::TestC::test_m',
        'A/tests/test_a.py::test_q[a',
    ])
    def test_an_id_main_ran_green_or_never_heard_of_is_cleared(self, node_id):
        assert gate_pass('tests.test_other::test_z').clears(A, [('A', node_id)])

    @pytest.mark.parametrize('module', ['pkg/sub', 'fused-memory'])
    def test_a_module_prefix_with_a_slash_or_a_hyphen(self, module):
        red = [(module, f'{module}/tests/test_a.py::test_x')]
        reported = {module: []}

        assert gate_pass(failing=reported).clears(frozenset({module}), red)
        assert not gate_pass('tests.test_a::test_x', failing=reported).clears(frozenset({module}), red)
        assert not gate_pass(
            f"{module.replace('/', '.')}.tests.test_a::test_x", failing=reported,
        ).clears(frozenset({module}), red)

    @pytest.mark.parametrize('skipped', [
        'tests.test_ab::test_x',
        'tests.test_a::test_xy',
        'sub.tests.test_a::test_x',
    ])
    def test_a_sibling_sharing_only_part_of_the_name_is_no_match(self, skipped):
        assert gate_pass(skipped).clears(A, [('A', RED_ID)])

    @pytest.mark.parametrize(('skipped', 'node_id'), [
        pytest.param('tests.test_a::test_x', RED_ID, id='module-relative'),
        pytest.param('A.tests.test_a::test_x', RED_ID, id='repo-rooted'),
        pytest.param('tests.test_a.TestC::test_m', 'A/tests/test_a.py::TestC::test_m', id='class-method'),
        pytest.param('tests.test_a', RED_ID, id='whole-file'),
        pytest.param('tests.test_a', 'A/tests/test_a.py::TestC::test_m', id='whole-file-class-method'),
        pytest.param('tests/test_a.py::tests.test_a', RED_ID, id='whole-file-under-xunit1'),
        pytest.param('tests.test_a::test_q[a b - c]', 'A/tests/test_a.py::test_q[a', id='cut-parametrization'),
    ])
    def test_an_id_main_skipped_is_not_cleared(self, skipped, node_id):
        assert not gate_pass(skipped).clears(A, [('A', node_id)])

    def test_an_id_the_gate_saw_fail_before_it_passed_is_not_cleared(self):
        passed = gate_pass(failing={'A': ['tests.test_a::test_x']})

        assert not passed.clears(A, [('A', RED_ID)])

    def test_a_red_that_names_no_id_is_not_cleared(self):
        assert not gate_pass().clears(A, [])

    def test_a_red_module_no_id_names_is_not_cleared(self):
        assert not gate_pass().clears(frozenset({'A', 'B'}), [('A', RED_ID)])

    def test_an_id_outside_the_red_modules_is_not_cleared(self):
        assert not gate_pass().clears(A, [('A', RED_ID), ('B', 'B/tests/test_b.py::test_y')])

    def test_a_red_module_without_a_report_from_the_gate_is_not_cleared(self):
        assert not gate_pass(failing={'B': []}).clears(A, [('A', RED_ID)])

    def test_one_unproven_id_among_proven_ones_is_not_cleared(self):
        proven = ('A', 'A/tests/test_a.py::test_proven')

        assert gate_pass('tests.test_a::test_x').clears(A, [proven])
        assert not gate_pass('tests.test_a::test_x').clears(A, [proven, ('A', RED_ID)])


class TestSkipIsAudited:
    @pytest.mark.parametrize(('task_id', 'attempt', 'audited'), [
        ('8', 4, True), ('15697', 5, True), ('20', 1, True),
        ('42', 1, False), ('15697', 1, False), ('7', 1, False),
    ])
    def test_the_sample_is_a_fixed_function_of_task_and_attempt(self, task_id, attempt, audited):
        assert skip_is_audited(task_id, attempt) is audited

    def test_about_one_in_ten_is_audited(self):
        calls = [(str(task), attempt) for task in range(10_000, 12_000) for attempt in range(1, 6)]
        audited = sum(skip_is_audited(task_id, attempt) for task_id, attempt in calls)

        assert 0.08 <= audited / len(calls) <= 0.12
