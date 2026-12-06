"""How the verify-cache audit names what failed, and which cache unit each name points at (tasks 5655, 9094)."""

from __future__ import annotations

import pytest

from orchestrator.verify import FailureKind, parse_pytest_failures
from orchestrator.verify_cache.audit_nodes import LegNode, PytestNode, parse_node
from orchestrator.verify_evidence import Leg


class TestPytestNode:
    def test_a_slashed_module_renders_and_parses_back(self):
        node = PytestNode('tests/scripts', 'tests/scripts/test_x.py::test_y[a-b]')

        assert str(node) == 'tests/scripts::tests/scripts/test_x.py::test_y[a-b]'
        assert parse_node(str(node)) == node

    def test_a_file_only_node_round_trips(self):
        assert parse_node('beta::tests/test_b.py') == PytestNode('beta', 'tests/test_b.py')

    @pytest.mark.parametrize('unqualified', ['tests/test_x.py::t', '::tests/test_x.py::t', 'tests/test_x.py'])
    def test_an_unqualified_id_is_not_an_audit_node(self, unqualified):
        assert parse_node(unqualified) is None

    def test_it_names_its_modules_test_unit(self):
        assert PytestNode('alpha', 'tests/test_a.py::t1').unit_id == 'module:alpha:test'


class TestLegNode:
    @pytest.mark.parametrize(('node', 'text'), [
        (LegNode('alpha', Leg.LINT), 'alpha::__leg__.py::lint'),
        (LegNode('tests/scripts', Leg.TYPE), 'tests/scripts::__leg__.py::type'),
    ])
    def test_it_renders_and_parses_back_as_a_leg_node(self, node, text):
        assert str(node) == text
        parsed = parse_node(text)
        assert isinstance(parsed, LegNode)
        assert parsed == node

    @pytest.mark.parametrize(('leg', 'unit_id'), [(Leg.LINT, 'module:alpha:lint'), (Leg.TYPE, 'module:alpha:type')])
    def test_it_names_its_legs_unit(self, leg, unit_id):
        assert LegNode('alpha', leg).unit_id == unit_id

    def test_a_test_leg_node_is_refused_naming_the_leg_and_module(self):
        with pytest.raises(ValueError) as refused:
            LegNode('alpha', Leg.TEST)

        assert "module 'alpha'" in str(refused.value)
        assert f'not the {Leg.TEST} leg' in str(refused.value)

    def test_the_lanes_failure_parse_reads_a_leg_node_as_one_failure(self):
        """The surface offline_lane_runs.py reads a detect's failing ids through."""
        node = LegNode('alpha', Leg.LINT)

        (failure,) = parse_pytest_failures(f'FAILED {node} - lint_command exited 1')

        assert (failure.node_id, failure.kind) == ('alpha::__leg__.py::lint', FailureKind.FAILED)
