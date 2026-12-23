"""A reconciliation stage is constructed with its collaborators and per-run inputs (task 9803, S12 γ2).

Contract C2 of plans/review-all-s12-reconciliation-run-lifecycle-and-stage-interface-prd.md:
the values a stage is built from are frozen, and each stage takes exactly its
own inputs type.
"""

from __future__ import annotations

import dataclasses
from typing import Any
from unittest.mock import MagicMock

import pytest

from fused_memory.models.reconciliation import StageId
from fused_memory.reconciliation.run_context import (
    EscalationEndpoint,
    PipelineInputs,
    ReconReportEndpoint,
    Stage1Inputs,
    Stage2Inputs,
    Stage3Inputs,
    StageCollaborators,
    require_stage_inputs,
)

# --- the γ2 values -----------------------------------------------------------


def _collaborators() -> StageCollaborators:
    return StageCollaborators(
        memory=MagicMock(),
        tasks=MagicMock(),
        journal=MagicMock(),
        config=MagicMock(),
        usage_gate=None,
        cost_store=None,
        known_projects={'dark_factory': '/tmp/df'},
        recon_report=ReconReportEndpoint(port=8003, state=None),
        escalation=EscalationEndpoint(queue=MagicMock()),
        degenerate_lock_busy_streaks=MagicMock(),
    )


@pytest.mark.parametrize(
    ('value', 'field'),
    [
        (ReconReportEndpoint(port=8003, state=None), 'port'),
        (EscalationEndpoint(queue=MagicMock(), url='http://127.0.0.1:9/mcp'), 'url'),
        (_collaborators(), 'memory'),
        (Stage1Inputs(), 'episode_limit'),
        (Stage2Inputs(), 'remediation_mode'),
        (Stage3Inputs(), 'filtered_task_tree'),
        (PipelineInputs(stage1=Stage1Inputs(), stage2=Stage2Inputs(), stage3=Stage3Inputs()), 'stage1'),
    ],
)
def test_construction_values_are_frozen(value, field):
    with pytest.raises(dataclasses.FrozenInstanceError):
        setattr(value, field, None)


def test_escalation_endpoint_url_defaults_to_none():
    queue = MagicMock()
    assert EscalationEndpoint(queue=queue) == EscalationEndpoint(queue=queue, url=None)


@pytest.mark.parametrize('inputs_type', [Stage1Inputs, Stage2Inputs, Stage3Inputs])
def test_inputs_with_no_arguments_hand_over_nothing(inputs_type):
    inputs = inputs_type()
    for field in dataclasses.fields(inputs):
        value = getattr(inputs, field.name)
        if field.name == 'remediation_mode':
            assert value is False
        else:
            assert value is None, f'{inputs_type.__name__}.{field.name} defaults to {value!r}'


def test_stage1_inputs_hold_finding_sequences_as_tuples():
    prior = [{'id': 'p'}]
    remediation = [{'id': 'r'}]
    inputs = Stage1Inputs(prior_s3_findings=prior, remediation_findings=remediation)
    prior.append({'id': 'late'})
    remediation.clear()
    assert inputs.prior_s3_findings == ({'id': 'p'},)
    assert inputs.remediation_findings == ({'id': 'r'},)


def test_pipeline_inputs_hand_each_stage_its_own_value():
    stage1, stage2, stage3 = Stage1Inputs(episode_limit=5), Stage2Inputs(remediation_mode=True), Stage3Inputs()
    inputs = PipelineInputs(stage1=stage1, stage2=stage2, stage3=stage3)
    assert inputs.for_stage(StageId.memory_consolidator) is stage1
    assert inputs.for_stage(StageId.task_knowledge_sync) is stage2
    assert inputs.for_stage(StageId.integrity_check) is stage3


def _assert_names(message: str, stage_id: StageId, expected: type, given: type) -> None:
    assert stage_id.value in message
    assert expected.__name__ in message
    assert given.__name__ in message


def test_pipeline_inputs_refuse_another_stages_inputs_in_a_slot():
    misplaced: Any = Stage2Inputs()
    with pytest.raises(TypeError) as excinfo:
        PipelineInputs(stage1=misplaced, stage2=Stage2Inputs(), stage3=Stage3Inputs())
    _assert_names(str(excinfo.value), StageId.memory_consolidator, Stage1Inputs, Stage2Inputs)


def test_require_stage_inputs_names_the_stage_and_both_types():
    with pytest.raises(TypeError) as excinfo:
        require_stage_inputs(StageId.memory_consolidator, Stage3Inputs())
    _assert_names(str(excinfo.value), StageId.memory_consolidator, Stage1Inputs, Stage3Inputs)


def test_require_stage_inputs_accepts_the_stages_own_type():
    require_stage_inputs(StageId.task_knowledge_sync, Stage2Inputs())
