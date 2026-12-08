"""The stale-premise judge for dependency_capability escalations (task 3048).

A ``dependency_capability`` L2 blocks a dependent because a cited dependency
was terminal while a check it declares failed on main.  These tests drive the
pure judge over Escalation values and plain task-row dicts; no queue, no
scheduler, no harness.
"""

from __future__ import annotations

import json
from dataclasses import replace
from typing import Any

import pytest
from escalation.models import Escalation

from orchestrator.dep_capability_premise import (
    PremiseState,
    PremiseVerdict,
    is_premise_record,
    judge_premise,
)

CHECK_NAME = 'bare-literal-rejected-by-nominal-overload'


def _record(**overrides: Any) -> Escalation:
    fields: dict[str, Any] = {
        'id': 'esc-5413-1',
        'task_id': '5413',
        'agent_role': 'orchestrator-scheduler',
        'severity': 'critical',
        'category': 'dependency_capability',
        'summary': 'dependency 5408 has not delivered its capability',
        'level': 2,
        'delivered_check_owner': {'task_id': '5408', 'check_name': CHECK_NAME, 'sidecar': None},
        **overrides,
    }
    return Escalation(**fields)


def _dependent(*deps: Any) -> dict[str, Any]:
    return {'id': '5413', 'dependencies': list(deps)}


def _dep_row(checks: Any) -> dict[str, Any]:
    return {'id': '5408', 'status': 'done', 'metadata': {'delivered_checks': checks}}


def _declaring_row() -> dict[str, Any]:
    return _dep_row([{'name': CHECK_NAME, 'kind': 'command', 'command': 'true'}])


class TestJudgePremise:
    def test_incident_shape_edge_rewired_away_is_edge_removed(self):
        verdict = judge_premise(
            _record(), dependent=_dependent(5409, 5476), dep_status='done', dep_row=None,
        )
        assert verdict.state is PremiseState.EDGE_REMOVED
        assert verdict.withdrawn is True
        assert verdict.cited_dep == '5408'
        assert verdict.check_name == CHECK_NAME
        assert verdict.current_deps == ('5409', '5476')

    def test_reopened_dep_is_dep_reopened(self):
        verdict = judge_premise(
            _record(), dependent=_dependent(5408, 5409), dep_status='pending', dep_row=None,
        )
        assert verdict.state is PremiseState.DEP_REOPENED
        assert verdict.withdrawn is True
        assert verdict.dep_status == 'pending'
        assert verdict.current_deps == ('5408', '5409')

    @pytest.mark.parametrize(
        'checks',
        [
            pytest.param([], id='emptied'),
            pytest.param([{'name': 'another-check', 'kind': 'command'}], id='renamed-away'),
        ],
    )
    def test_dep_no_longer_declaring_the_check_is_check_undeclared(self, checks):
        verdict = judge_premise(
            _record(), dependent=_dependent(5408, 5409), dep_status='done',
            dep_row=_dep_row(checks),
        )
        assert verdict.state is PremiseState.CHECK_UNDECLARED
        assert verdict.withdrawn is True

    def test_edge_present_dep_done_check_declared_is_intact(self):
        verdict = judge_premise(
            _record(), dependent=_dependent(5408, 5409), dep_status='done',
            dep_row=_declaring_row(),
        )
        assert verdict.state is PremiseState.INTACT
        assert verdict.withdrawn is False

    def test_any_terminal_status_keeps_the_premise(self):
        verdict = judge_premise(
            _record(), dependent=_dependent(5408), dep_status='cancelled',
            dep_row=_declaring_row(),
        )
        assert verdict.state is PremiseState.INTACT
        assert verdict.withdrawn is False

    def test_json_string_metadata_is_read_not_misjudged_as_empty(self):
        row = _declaring_row()
        row['metadata'] = json.dumps(row['metadata'])
        verdict = judge_premise(
            _record(), dependent=_dependent(5408), dep_status='done', dep_row=row,
        )
        assert verdict.state is PremiseState.INTACT

    @pytest.mark.parametrize(
        ('dependent', 'dep_status', 'dep_row'),
        [
            pytest.param(None, 'done', None, id='dependent-row-missing'),
            pytest.param(_dependent(5408), None, None, id='dep-status-missing'),
            pytest.param(_dependent(5408), 'done', None, id='dep-row-missing'),
            pytest.param(
                _dependent(5408), 'done', _dep_row(['not-a-dict', {'name': 'other'}]),
                id='only-unreadable-entry-could-be-the-check',
            ),
            pytest.param(
                _dependent(5408), 'done', {'id': '5408', 'metadata': '{not json'},
                id='metadata-unreadable',
            ),
        ],
    )
    def test_unreadable_evidence_never_withdraws(self, dependent, dep_status, dep_row):
        verdict = judge_premise(
            _record(), dependent=dependent, dep_status=dep_status, dep_row=dep_row,
        )
        assert verdict.state is PremiseState.UNREADABLE
        assert verdict.withdrawn is False

    def test_verdict_is_a_frozen_value(self):
        verdict = judge_premise(
            _record(), dependent=_dependent(5409), dep_status='done', dep_row=None,
        )
        assert isinstance(verdict, PremiseVerdict)
        with pytest.raises(AttributeError):
            verdict.state = PremiseState.INTACT  # type: ignore[misc]


class TestIsPremiseRecord:
    def test_the_filed_record_is_a_premise_record(self):
        assert is_premise_record(_record()) is True

    @pytest.mark.parametrize(
        'overrides',
        [
            pytest.param({'category': 'task_failure'}, id='other-category'),
            pytest.param({'agent_role': 'orchestrator-deterministic'}, id='other-role'),
            pytest.param({'delivered_check_owner': None}, id='owner-less'),
            pytest.param({'status': 'dismissed'}, id='not-pending'),
            pytest.param({'members': ['esc-9999-1']}, id='cluster-parent'),
        ],
    )
    def test_other_records_are_not_premise_records(self, overrides):
        assert is_premise_record(replace(_record(), **overrides)) is False
