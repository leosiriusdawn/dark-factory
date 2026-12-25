"""The architect's handle on the ``_branch_growth`` record (task 5732).

``update_plan_metadata(request_growth_revalidation=True)`` asks for one more
growth-triggered revalidation, and ``create_plan`` carries the record so a
re-plan cannot reset the bound. Driven through plan_tools' module functions
against a real TaskArtifacts, with no git.
"""
from __future__ import annotations

import json
from pathlib import Path

import pytest

from orchestrator.artifacts import PlanState, TaskArtifacts
from orchestrator.branch_growth import BRANCH_GROWTH_KEY, BranchGrowth, stamp_branch_growth
from orchestrator.mcp.plan_tools import (
    _add_plan_step,
    _confirm_plan,
    _create_plan,
    _update_plan_metadata,
)


@pytest.fixture()
def artifacts(tmp_path: Path) -> TaskArtifacts:
    ta = TaskArtifacts(tmp_path)
    ta.init('42', 'T', 'd')
    assert _create_plan(ta, '42', 'T', 'A', ['pkg/a.py'])['status'] == 'ok'
    assert _add_plan_step(ta, 'step-1', 'test', 'red')['status'] == 'ok'
    assert _add_plan_step(ta, 'step-2', 'impl', 'green')['status'] == 'ok'
    assert _confirm_plan(ta)['status'] == 'ok'
    return ta


def _plan_bytes(ta: TaskArtifacts) -> bytes:
    return ta.artifact_path('plan.json').read_bytes()


def _store_raw_record(ta: TaskArtifacts, value: object) -> None:
    document = json.loads(_plan_bytes(ta))
    document[BRANCH_GROWTH_KEY] = value
    ta.artifact_path('plan.json').write_text(json.dumps(document))


class TestRequestGrowthRevalidation:
    def test_a_spent_allowance_is_regranted_keeping_the_rest(self, artifacts: TaskArtifacts):
        stamp_branch_growth(artifacts, lambda g: g.reviewed_at(23).spent())
        steps_before = artifacts.read_plan()['steps']

        response = _update_plan_metadata(artifacts, request_growth_revalidation=True)

        assert response['status'] == 'ok'
        assert response['growth_revalidations_remaining'] == 1
        plan = artifacts.read_plan_model()
        assert plan is not None
        assert plan.state is PlanState.CONFIRMED
        assert artifacts.read_plan()['steps'] == steps_before
        assert BranchGrowth.from_plan(artifacts.read_plan()) == BranchGrowth(reviewed_at_commits=23, remaining=1)

    def test_a_second_request_does_not_stockpile(self, artifacts: TaskArtifacts):
        stamp_branch_growth(artifacts, BranchGrowth.spent)

        _update_plan_metadata(artifacts, request_growth_revalidation=True)
        response = _update_plan_metadata(artifacts, request_growth_revalidation=True)

        assert response['growth_revalidations_remaining'] == 1
        assert artifacts.read_plan()[BRANCH_GROWTH_KEY]['remaining'] == 1

    def test_without_the_request_no_record_is_written(self, artifacts: TaskArtifacts):
        response = _update_plan_metadata(artifacts, files=['pkg/a.py', 'pkg/b.py'])

        assert response['status'] == 'ok'
        assert 'growth_revalidations_remaining' not in response
        assert BRANCH_GROWTH_KEY not in artifacts.read_plan()

    def test_a_malformed_record_is_refused_not_overwritten(self, artifacts: TaskArtifacts):
        _store_raw_record(artifacts, {'reviewed_at_commits': -4, 'remaining': 0})
        before = _plan_bytes(artifacts)

        response = _update_plan_metadata(artifacts, files=['pkg/z.py'], request_growth_revalidation=True)

        assert response['status'] == 'error'
        assert BRANCH_GROWTH_KEY in response['message']
        assert _plan_bytes(artifacts) == before


class TestCreatePlanCarry:
    def test_a_well_formed_record_survives_a_re_plan(self, artifacts: TaskArtifacts):
        stamp_branch_growth(artifacts, lambda g: g.reviewed_at(31).spent())
        stored = artifacts.read_plan()[BRANCH_GROWTH_KEY]

        assert _create_plan(artifacts, '42', 'Re-plan', 'A2', ['pkg/b.py'])['status'] == 'ok'

        assert artifacts.read_plan()[BRANCH_GROWTH_KEY] == stored == {'reviewed_at_commits': 31, 'remaining': 0}

    def test_a_malformed_record_is_dropped_by_a_re_plan(self, artifacts: TaskArtifacts):
        _store_raw_record(artifacts, 'garbage')

        assert _create_plan(artifacts, '42', 'Re-plan', 'A2', ['pkg/b.py'])['status'] == 'ok'

        assert BRANCH_GROWTH_KEY not in artifacts.read_plan()
