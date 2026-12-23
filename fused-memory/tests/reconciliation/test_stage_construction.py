"""A reconciliation stage is constructed with its collaborators and per-run inputs (task 9803, S12 γ2).

Contract C2 of plans/review-all-s12-reconciliation-run-lifecycle-and-stage-interface-prd.md:
the values a stage is built from are frozen, and each stage takes exactly its
own inputs type.
"""

from __future__ import annotations

import dataclasses
from typing import Any
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from fused_memory.config.schema import ReconciliationConfig
from fused_memory.models.reconciliation import StageId, Watermark
from fused_memory.reconciliation.cli_stage_runner import StageResult
from fused_memory.reconciliation.run_context import (
    EscalationEndpoint,
    PayloadResult,
    PipelineInputs,
    ReconReportEndpoint,
    Stage1Inputs,
    Stage2Inputs,
    Stage3Inputs,
    StageCollaborators,
    require_stage_inputs,
)
from fused_memory.reconciliation.stages.integrity_check import IntegrityCheck
from fused_memory.reconciliation.stages.task_knowledge_sync import TaskKnowledgeSync
from reconciliation.stage_builders import build_stage, mock_stage_deps, run_stage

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


# --- a stage is constructed with its collaborators ---------------------------

RUNNER = 'fused_memory.reconciliation.stages.base.run_stage_via_cli'
ESCALATION_URL = 'http://127.0.0.1:9/mcp'


class _QuietAssembly:
    """Mixin: a trivial payload and no post-processing, so a run reaches the runner and nothing else."""

    async def assemble_payload(self, events, watermark, prior_reports, run) -> PayloadResult[Any]:
        return PayloadResult(text='## payload', stats={}, carry=())

    async def after_report(self, report, payload, run, *, events, prior_reports) -> None:
        return None


class _QuietSync(_QuietAssembly, TaskKnowledgeSync):
    pass


class _QuietCheck(_QuietAssembly, IntegrityCheck):
    pass


class _RecordingReconState:
    """A recon-report state that records start_report and then fails it, so the run stops before the CLI."""

    def __init__(self) -> None:
        self.started: list[dict] = []

    def start_report(self, run_id: str, stage: str, project_id: str) -> dict:
        self.started.append({'run_id': run_id, 'stage': stage, 'project_id': project_id})
        raise RuntimeError('recorded')


def _deps(tmp_path) -> dict:
    deps = mock_stage_deps()
    deps['journal'].data_dir = tmp_path
    deps['config'] = ReconciliationConfig(enabled=True, explore_codebase_root=str(tmp_path))
    return deps


def _runner() -> AsyncMock:
    return AsyncMock(
        return_value=StageResult(success=True, report={'summary': 'ok', 'stats': {}, 'flagged_items': []}),
    )


async def _mcp_servers(stage) -> dict:
    runner = _runner()
    with patch(RUNNER, new=runner):
        await run_stage(stage, [], Watermark(project_id='test_project'), [], run_id='r-collab')
    runner.assert_awaited_once()
    return runner.await_args_list[-1].kwargs['mcp_config']['mcpServers']


def test_build_stage_hands_the_stage_one_collaborators_bundle():
    deps = {**mock_stage_deps(), 'usage_gate': object(), 'cost_store': object()}

    stage = build_stage(TaskKnowledgeSync, deps)

    collaborators = stage.collaborators
    assert isinstance(collaborators, StageCollaborators)
    assert collaborators.memory is deps['memory_service']
    assert collaborators.tasks is deps['taskmaster']
    assert collaborators.journal is deps['journal']
    assert collaborators.config is deps['config']
    assert collaborators.usage_gate is deps['usage_gate']
    assert collaborators.cost_store is deps['cost_store']


def test_escalation_keywords_become_the_escalation_endpoint():
    queue = MagicMock()

    with_url = build_stage(TaskKnowledgeSync, mock_stage_deps(), escalation_url=ESCALATION_URL, escalation_queue=queue)
    queue_only = build_stage(TaskKnowledgeSync, mock_stage_deps(), escalation_queue=queue)
    neither = build_stage(TaskKnowledgeSync, mock_stage_deps())

    assert with_url.collaborators.escalation == EscalationEndpoint(queue=queue, url=ESCALATION_URL)
    assert queue_only.collaborators.escalation == EscalationEndpoint(queue=queue, url=None)
    assert neither.collaborators.escalation is None


def test_recon_report_keywords_become_the_recon_report_endpoint():
    state = _RecordingReconState()

    stage = build_stage(IntegrityCheck, mock_stage_deps(), recon_report_port=8123, recon_report_state=state)

    assert stage.collaborators.recon_report == ReconReportEndpoint(port=8123, state=state)


def test_stage_views_read_the_collaborators():
    known = {'dark_factory': '/home/leo/src/dark-factory'}
    queue = MagicMock()
    deps = mock_stage_deps()

    stage = build_stage(TaskKnowledgeSync, deps, known_projects=known, escalation_queue=queue)

    assert stage.memory is stage.collaborators.memory is deps['memory_service']
    assert stage.taskmaster is stage.collaborators.tasks is deps['taskmaster']
    assert stage.journal is stage.collaborators.journal
    assert stage.config is stage.collaborators.config
    assert dict(stage.known_projects) == known
    assert stage.escalation_queue is queue


@pytest.mark.parametrize('view', ['memory', 'known_projects', 'collaborators'])
def test_stage_views_are_read_only(view):
    stage = build_stage(TaskKnowledgeSync, mock_stage_deps())

    with pytest.raises(AttributeError):
        setattr(stage, view, MagicMock())


def test_no_escalation_endpoint_means_no_escalation_queue():
    stage = build_stage(TaskKnowledgeSync, mock_stage_deps())

    assert stage.escalation_queue is None


@pytest.mark.asyncio
async def test_an_escalation_url_reaches_the_runner_of_a_stage_that_connects_the_server(tmp_path):
    queue = MagicMock()
    stage = build_stage(_QuietSync, _deps(tmp_path), escalation_url=ESCALATION_URL, escalation_queue=queue)

    servers = await _mcp_servers(stage)

    assert servers['escalation']['url'] == ESCALATION_URL
    assert 'X-Escalation-Project' in servers['escalation']['headers']


@pytest.mark.asyncio
async def test_a_queue_without_a_url_connects_no_escalation_server(tmp_path):
    queue = MagicMock()
    stage = build_stage(_QuietSync, _deps(tmp_path), escalation_queue=queue)

    servers = await _mcp_servers(stage)

    assert 'escalation' not in servers
    assert stage.escalation_queue is queue


@pytest.mark.asyncio
async def test_a_stage_that_does_not_connect_the_server_gets_no_escalation_entry(tmp_path):
    stage = build_stage(_QuietCheck, _deps(tmp_path), escalation_url=ESCALATION_URL, escalation_queue=MagicMock())

    servers = await _mcp_servers(stage)

    assert 'escalation' not in servers


@pytest.mark.asyncio
async def test_the_recon_report_entry_carries_the_collaborators_port(tmp_path):
    stage = build_stage(_QuietCheck, _deps(tmp_path), recon_report_port=8123)

    servers = await _mcp_servers(stage)

    assert servers['recon-report']['url'].startswith('http://127.0.0.1:8123/')


@pytest.mark.asyncio
async def test_start_report_is_called_on_the_collaborators_recon_report_state(tmp_path):
    state = _RecordingReconState()
    stage = build_stage(_QuietCheck, _deps(tmp_path), recon_report_state=state)

    await run_stage(stage, [], Watermark(project_id='test_project'), [], run_id='r-state')

    assert state.started == [
        {'run_id': 'r-state', 'stage': StageId.integrity_check.value, 'project_id': 'test_project'},
    ]
