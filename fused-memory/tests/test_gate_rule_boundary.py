"""Boundary row 23, consumer side: each fused-memory gate reader answers with the C6 property it names.

The classification table with hard-coded answers is shared/tests/test_gate_declaration.py. Here
the oracle is the property itself (``shared/src/shared/gate_declaration.py::GateDeclaration``),
so a consumer that drifts from the rule fails whatever its own copy of a shape says. The shapes
are defined locally: a test file never imports another test file's fixtures.
"""

from __future__ import annotations

from typing import Any

import pytest
from shared.gate_declaration import gate_declaration

from fused_memory.middleware.operational_routing_guard import inject_operational_routing
from fused_memory.middleware.recurring_gate_guard import find_open_gate, is_gate_submission
from fused_memory.reconciliation.blocked_gate_audit_section import select_blocked_gate_tasks
from fused_memory.reconciliation.consolidation_gate import (
    GATE_METADATA_KEY,
    declared_gate_topic,
    handrolled_member_enumeration,
)
from fused_memory.reconciliation.curator_gate_resolution_sweep import extract_open_gate_task_ids
from fused_memory.reconciliation.gate_owned_finding_phrasing import extract_human_gated_task_ids

_DEPLOY_BEFORE_DONE = {'kind': 'deploy', 'services': ['fused-memory']}
_GATE_TOPIC = 'review-issues-detail-omits-suggestions'
_MEMORY_ID = '00000000-0000-4000-8000-000000000001'
_SCRIPT_BEFORE_DONE = {'kind': 'script', 'script': 'scripts/check.sh'}

# Row-23 shapes, plus the stored curator-gate shape the consolidation builder writes.
ROW_23_SHAPES: dict[str, dict[str, Any]] = {
    'row1-reify-5376-operational-normal-task': {'execution_class': 'operational'},
    'row2-dark-factory-2963-stray-gate-mode': {'task_kind': 'normal', 'operational_mode': 'gate'},
    'row3-deterministic-always-escalates': {'task_kind': 'deterministic', 'always_escalates': True},
    'row4-act-then-ask-before-done': {
        'task_kind': 'deterministic',
        'always_escalates': True,
        'before_done': _DEPLOY_BEFORE_DONE,
    },
    'row5-decision-submission': {'execution_class': 'decision'},
    'row6-deterministic-before-done-no-escalation': {
        'task_kind': 'deterministic',
        'before_done': _SCRIPT_BEFORE_DONE,
    },
    'row7-always-escalates-string-false': {'task_kind': 'deterministic', 'always_escalates': 'false'},
    'row8-operational-mode-explicit-none': {'task_kind': 'deterministic', 'operational_mode': None},
    'stored-curator-gate': {
        'execution_class': 'operational',
        'operational_mode': 'gate',
        'task_kind': 'deterministic',
        'always_escalates': True,
    },
}

_SHAPE_PARAMS = pytest.mark.parametrize(
    'shape', list(ROW_23_SHAPES.values()), ids=list(ROW_23_SHAPES)
)


def _row(metadata: dict[str, Any], *, task_id: str = '5902', status: str = 'pending') -> dict[str, Any]:
    """A stored task row in the `_row_to_task` wire shape (`id` is a string)."""
    return {'id': task_id, 'title': 'GATE: task 5879 needs a ruling', 'status': status, 'metadata': metadata}


class TestSubmissionClassifier:
    """recurring_gate_guard.is_gate_submission is the rule read after the submit-time coercion."""

    @_SHAPE_PARAMS
    def test_a_submission_is_classified_after_inject_operational_routing(self, shape):
        """The consumer-map row: the classifier names the C6 property it reads.

        This mirrors is_gate_submission's body, so it fails only if that body stops
        composing the coercion with the rule; test_named_submission_answers is the
        behavioural pin.
        """
        expected = gate_declaration(inject_operational_routing(dict(shape))).is_human_gate

        assert is_gate_submission(dict(shape)) is expected

    @pytest.mark.parametrize(
        ('shape_id', 'expected'),
        [
            ('row1-reify-5376-operational-normal-task', True),
            ('row2-dark-factory-2963-stray-gate-mode', False),
            ('row3-deterministic-always-escalates', True),
            ('row4-act-then-ask-before-done', True),
            ('row5-decision-submission', True),
            ('row6-deterministic-before-done-no-escalation', False),
            ('row7-always-escalates-string-false', False),
            ('row8-operational-mode-explicit-none', False),
            ('stored-curator-gate', True),
        ],
    )
    def test_named_submission_answers(self, shape_id, expected):
        """Hard-coded answers for every shape: the behavioural pin on the submission classifier."""
        assert is_gate_submission(dict(ROW_23_SHAPES[shape_id])) is expected


class TestStoredCarrier:
    """find_open_gate reads a stored row on its stored shape, never re-coerced."""

    @_SHAPE_PARAMS
    def test_a_stored_row_is_a_carrier_exactly_when_it_is_a_human_gate(self, shape):
        hit = find_open_gate([_row({**shape, 'gate_subject': '5879'})], '5879')

        assert (hit is not None) is gate_declaration(shape).is_human_gate

    @pytest.mark.parametrize(
        ('shape_id', 'expected'),
        [
            ('row1-reify-5376-operational-normal-task', False),
            ('row2-dark-factory-2963-stray-gate-mode', False),
            ('row3-deterministic-always-escalates', True),
            ('row4-act-then-ask-before-done', True),
        ],
    )
    def test_named_stored_answers(self, shape_id, expected):
        hit = find_open_gate([_row({**ROW_23_SHAPES[shape_id], 'gate_subject': '5879'})], '5879')

        assert (hit is not None) is expected


class TestClosureReaders:
    """The consolidation closure readers are armed exactly by GateDeclaration.is_curator_gate."""

    @_SHAPE_PARAMS
    def test_declared_gate_topic_needs_a_curator_gate(self, shape):
        with_block = {**shape, GATE_METADATA_KEY: {'topic': _GATE_TOPIC}}

        topic = declared_gate_topic(with_block)

        assert (topic is not None) is gate_declaration(shape).is_curator_gate

    @_SHAPE_PARAMS
    def test_handrolled_member_enumeration_needs_a_curator_gate(self, shape):
        with_members = {**shape, 'memory_ids': [_MEMORY_ID]}

        hit = handrolled_member_enumeration(with_members)

        assert (hit is not None) is gate_declaration(shape).is_curator_gate


def _active(metadata: dict[str, Any]) -> list[dict[str, Any]]:
    """One active task as FilteredTaskTree.active_tasks carries it (blocked, the gate's resting state)."""
    return [{'id': 645, 'status': 'blocked', 'metadata': dict(metadata)}]


class TestReconSelectors:
    """Each recon selector reads the property lambda's table names: the rule, or its own named selector."""

    @_SHAPE_PARAMS
    def test_the_phrasing_selector_reads_is_human_gate(self, shape):
        selected = extract_human_gated_task_ids(_active(shape)) == ['645']

        assert selected is gate_declaration(shape).is_human_gate

    @_SHAPE_PARAMS
    def test_the_blocked_gate_audit_reads_awaits_human_after_deterministic_step(self, shape):
        selected = [task['id'] for task in select_blocked_gate_tasks(_active(shape))] == [645]

        assert selected is gate_declaration(shape).awaits_human_after_deterministic_step

    def test_the_blocked_gate_audit_also_selects_a_stamped_row(self):
        stamped = {
            **ROW_23_SHAPES['row2-dark-factory-2963-stray-gate-mode'],
            'gate_escalated_at': '2026-12-01T00:00:00+00:00',
        }

        assert gate_declaration(stamped).has_gate_escalated_at is True
        assert [task['id'] for task in select_blocked_gate_tasks(_active(stamped))] == [645]

    @_SHAPE_PARAMS
    def test_the_curator_sweep_reads_carries_curator_resolution_mode(self, shape):
        selected = extract_open_gate_task_ids(_active(shape)) == ['645']

        assert selected is gate_declaration(shape).carries_curator_resolution_mode
