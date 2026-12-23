"""The plan-tools ``record_premise_correction`` tool (task 4560).

An architect records a premise of the task text it refuted while planning the
real remedy; the workflow later writes it back to the task. A sibling of
``test_plan_tools_supersede_decision.py``; the record's own rules are driven in
``test_premise_correction.py``.
"""
from __future__ import annotations

import pytest

from orchestrator.artifacts import Plan, PlanState, TaskArtifacts
from orchestrator.mcp import plan_tools
from orchestrator.mcp.markup_sink import MarkupChannels
from orchestrator.mcp.plan_tools import (
    _add_plan_step,
    _confirm_plan,
    _create_plan,
    _record_premise_correction,
)
from orchestrator.premise_correction import PREMISE_CORRECTIONS_PLAN_KEY

_PREMISE = 'The live_workflow_contradiction detector exists'
_EVIDENCE = 'git grep finds no such symbol on any ref'
_CORRECTION = 'The remedy is a new contradiction check in steward.py'


@pytest.fixture()
def artifacts(tmp_path):
    a = TaskArtifacts(tmp_path)
    a.init('test-1', 'Test task', 'A test')
    return a


def _seed_plan(artifacts: TaskArtifacts) -> None:
    _create_plan(artifacts, 'test-1', 'Test task', 'Analysis', ['mod_a/foo.py'])
    _add_plan_step(artifacts, 'step-1', 'test', 'Write test for foo')


def _record(artifacts: TaskArtifacts, **overrides) -> dict:
    arguments = {
        'premise': _PREMISE,
        'evidence': _EVIDENCE,
        'correction': _CORRECTION,
        **overrides,
    }
    return _record_premise_correction(artifacts, **arguments)


def _plan_bytes(artifacts: TaskArtifacts) -> bytes:
    return artifacts.artifact_path('plan.json').read_bytes()


def test_without_a_plan_it_refuses_and_writes_nothing(artifacts):
    result = _record(artifacts)

    assert result['status'] == 'error'
    assert not artifacts.artifact_path('plan.json').exists()


def test_it_records_the_correction_in_the_plan(artifacts):
    _seed_plan(artifacts)

    result = _record(artifacts)

    assert result == {'status': 'ok', 'premise_corrections': 1}
    assert artifacts.read_plan()[PREMISE_CORRECTIONS_PLAN_KEY] == [{
        'premise': _PREMISE,
        'evidence': _EVIDENCE,
        'correction': _CORRECTION,
        'corrected_task_title': '',
    }]


def test_a_blank_premise_is_refused_naming_the_field(artifacts):
    _seed_plan(artifacts)
    before = _plan_bytes(artifacts)

    result = _record(artifacts, premise='   ')

    assert result['status'] == 'error'
    assert result['field'] == 'premise'
    assert _plan_bytes(artifacts) == before


def test_recording_the_same_correction_twice_keeps_one_entry(artifacts):
    _seed_plan(artifacts)

    _record(artifacts)
    result = _record(artifacts)

    assert result['premise_corrections'] == 1
    assert len(artifacts.read_plan()[PREMISE_CORRECTIONS_PLAN_KEY]) == 1


def test_recording_after_confirmation_keeps_the_plan_confirmed(artifacts):
    _seed_plan(artifacts)
    assert _confirm_plan(artifacts)['status'] == 'ok'

    assert _record(artifacts)['status'] == 'ok'

    assert Plan.from_json(artifacts.read_plan()).state is not PlanState.PARTIAL


@pytest.mark.asyncio
async def test_the_tool_is_registered_and_dispatches(artifacts):
    _seed_plan(artifacts)
    server = plan_tools.create_server(artifacts, channels=MarkupChannels.production())

    listed = {tool.name for tool in await server.list_tools()}
    assert 'record_premise_correction' in listed

    tool = await server.get_tool('record_premise_correction')
    assert tool is not None
    result = await tool.run({
        'premise': _PREMISE,
        'evidence': _EVIDENCE,
        'correction': _CORRECTION,
        'corrected_task_title': 'Add a contradiction check to the steward',
    })

    assert result.structured_content is not None
    assert result.structured_content['status'] == 'ok'
    [entry] = artifacts.read_plan()[PREMISE_CORRECTIONS_PLAN_KEY]
    assert entry['corrected_task_title'] == 'Add a contradiction check to the steward'
