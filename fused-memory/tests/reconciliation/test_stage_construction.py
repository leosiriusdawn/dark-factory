"""A reconciliation stage is constructed with its collaborators and per-run inputs (task 9803, S12 γ2).

Contract C2 of plans/review-all-s12-reconciliation-run-lifecycle-and-stage-interface-prd.md:
the values a stage is built from are frozen, and each stage takes exactly its
own inputs type.
"""

from __future__ import annotations

import dataclasses
from datetime import UTC, datetime
from typing import Any
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from fused_memory.config.schema import ReconciliationConfig
from fused_memory.models.reconciliation import AssembledPayload, StageId, StageReport, Watermark
from fused_memory.reconciliation.cli_stage_runner import StageResult
from fused_memory.reconciliation.run_context import (
    EscalationEndpoint,
    PayloadResult,
    PipelineInputs,
    ReconReportEndpoint,
    RunContext,
    Stage1Inputs,
    Stage2Inputs,
    Stage3Inputs,
    StageCollaborators,
    require_stage_inputs,
)
from fused_memory.reconciliation.stages.base import BaseStage
from fused_memory.reconciliation.stages.integrity_check import IntegrityCheck
from fused_memory.reconciliation.stages.memory_consolidator import MemoryConsolidator
from fused_memory.reconciliation.stages.task_knowledge_sync import TaskKnowledgeSync
from fused_memory.reconciliation.task_filter import FilteredTaskTree, filter_task_tree
from reconciliation.consolidator_fixtures import make_consolidator
from reconciliation.stage_builders import (
    assemble,
    build_stage,
    mock_stage_deps,
    run_context,
    run_stage,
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

    def get_assembled_report(self, run_id: str, stage: str) -> dict | None:
        raise AssertionError('the run stops at start_report')

    def apply_citation_verification(self, run_id: str, results: list[dict]) -> dict:
        raise AssertionError('the run stops at start_report')

    def get_findings_for_run(self, run_id: str) -> list[dict]:
        raise AssertionError('the run stops at start_report')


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


@pytest.mark.parametrize('view', ['memory', 'known_projects', 'collaborators', 'inputs'])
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


# --- a stage is constructed with its per-run inputs --------------------------

FENCE = datetime(2026, 3, 4, 5, 6, 7, tzinfo=UTC)


def _tree(task_id: int, title: str) -> FilteredTaskTree:
    return filter_task_tree({'tasks': [{'id': task_id, 'title': title, 'status': 'pending'}]})


class _Stub(_QuietAssembly, BaseStage):
    pass


def _inputs_cases() -> list:
    tree = _tree(1, 'one')
    return [
        pytest.param(MemoryConsolidator, {}, {'episode_limit': 5, 'filtered_task_tree': tree},
                     Stage1Inputs(episode_limit=5, filtered_task_tree=tree), id='stage1'),
        pytest.param(MemoryConsolidator, {}, {}, Stage1Inputs(), id='stage1-none'),
        pytest.param(TaskKnowledgeSync, {}, {'remediation_mode': True},
                     Stage2Inputs(remediation_mode=True), id='stage2'),
        pytest.param(IntegrityCheck, {}, {'filtered_task_tree': tree},
                     Stage3Inputs(filtered_task_tree=tree), id='stage3'),
        pytest.param(_Stub, {'stage_id': StageId.integrity_check}, {}, Stage3Inputs(), id='stub-as-stage3'),
    ]


@pytest.mark.parametrize(('stage_cls', 'identity', 'keywords', 'expected'), _inputs_cases())
def test_build_stage_hands_each_stage_its_own_inputs_type(stage_cls, identity, keywords, expected):
    stage = build_stage(stage_cls, mock_stage_deps(), **identity, **keywords)

    assert stage.inputs == expected


def test_an_input_the_stage_does_not_take_names_the_stage_and_the_accepted_inputs():
    with pytest.raises(TypeError) as excinfo:
        build_stage(TaskKnowledgeSync, mock_stage_deps(), episode_limit=5)

    message = str(excinfo.value)
    assert 'TaskKnowledgeSync' in message
    assert "'episode_limit'" in message
    for name in ('filtered_task_tree', 'filtered_task_tree_fetched_at', 'remediation_mode'):
        assert name in message


def test_the_cycle_fence_is_not_a_stage_input():
    with pytest.raises(TypeError, match='cycle_fence_time'):
        build_stage(MemoryConsolidator, mock_stage_deps(), cycle_fence_time=FENCE)


def test_a_stage_refuses_another_stages_inputs():
    with pytest.raises(TypeError) as excinfo:
        build_stage(MemoryConsolidator, mock_stage_deps(), inputs=Stage2Inputs())

    _assert_names(str(excinfo.value), StageId.memory_consolidator, Stage1Inputs, Stage2Inputs)


def test_a_stages_inputs_fields_cannot_be_set():
    stage = build_stage(MemoryConsolidator, mock_stage_deps(), episode_limit=5)

    for field in dataclasses.fields(stage.inputs):
        with pytest.raises(dataclasses.FrozenInstanceError):
            setattr(stage.inputs, field.name, None)


def _fenced(stage) -> RunContext:
    return dataclasses.replace(run_context(stage), cycle_fence=FENCE)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    'keywords',
    [{}, {'assembled_payload': AssembledPayload(events=[], context_items={})}],
    ids=['time-windowed', 'assembled'],
)
async def test_stage1_renders_the_cycle_fence_of_its_run_context(keywords):
    stage = make_consolidator(**keywords)

    text = await assemble(stage, [], Watermark(project_id='test_project'), [], run=_fenced(stage))

    assert f'This cycle started at {FENCE.isoformat()}.' in text


@pytest.mark.asyncio
async def test_stage1_built_with_remediation_findings_assembles_the_findings_only_payload():
    stage = make_consolidator(remediation_findings=[{'description': 'fix the dangling edge'}])

    text = await assemble(stage, [], Watermark(project_id='test_project'), [])

    assert text.startswith('## Remediation Run — Stage 1')
    assert 'fix the dangling edge' in text
    assert stage.inputs.remediation_findings == ({'description': 'fix the dangling edge'},)


@pytest.mark.asyncio
async def test_stage1_built_without_limits_names_stage1_inputs():
    stage = make_consolidator(episode_limit=None, memory_limit=None)

    with pytest.raises(ValueError, match='Stage1Inputs'):
        await assemble(stage, [], Watermark(project_id='test_project'), [])


def _stage2_deps() -> dict:
    deps = mock_stage_deps()
    memory = deps['memory_service']
    memory.get_episodes.return_value = []
    memory.mem0.get_all.return_value = {'results': []}
    memory.get_status.return_value = {}
    memory.earliest_unfinished_graphiti_write_start = MagicMock(return_value=None)
    deps['taskmaster'].get_tasks.return_value = {'tasks': []}
    return deps


@pytest.mark.asyncio
async def test_stage2_built_in_remediation_mode_leaves_out_the_proactive_sections():
    stage = build_stage(TaskKnowledgeSync, _stage2_deps(), remediation_mode=True)

    text = await assemble(stage, [], Watermark(project_id='test_project'), [])

    assert stage.inputs.remediation_mode is True
    assert '### Proactive Task Sample' not in text


def test_stage3_spot_check_reads_the_tree_of_its_inputs():
    tree = FilteredTaskTree(active_tasks=[
        {'id': '1654', 'title': 'impl(step-1)', 'status': 'in-progress'},
        {'id': '1655', 'title': 'test(step-2) write failing test', 'status': 'pending'},
    ])
    stage = build_stage(IntegrityCheck, mock_stage_deps(), filtered_task_tree=tree)
    now = datetime.now(UTC)
    report = StageReport(stage=StageId.integrity_check, started_at=now, completed_at=now, items_flagged=[], stats={})

    stage.record_task_dump_spot_check(report)

    assert stage.inputs.filtered_task_tree is tree
    assert report.stats['task_dump_spot_check']['contaminated'] is True


@pytest.mark.medium
@pytest.mark.asyncio
async def test_one_stage_instance_per_run_renders_only_its_own_inputs():
    """Boundary row 9 of the S12 PRD: two runs' stages share no inputs."""
    first_tree, second_tree = _tree(101, 'first run task'), _tree(202, 'second run task')
    first = make_consolidator(filtered_task_tree=first_tree)
    second = make_consolidator(filtered_task_tree=second_tree)
    first_inputs, second_inputs = first.inputs, second.inputs

    first_text = await assemble(first, [], Watermark(project_id='test_project'), [], run=run_context(first, run_id='r-1'))
    second_text = await assemble(second, [], Watermark(project_id='test_project'), [], run=run_context(second, run_id='r-2'))

    assert 'first run task' in first_text and 'second run task' not in first_text
    assert 'second run task' in second_text and 'first run task' not in second_text
    assert first.inputs is first_inputs and first_inputs == Stage1Inputs(
        episode_limit=5, memory_limit=10, filtered_task_tree=first_tree,
    )
    assert second.inputs is second_inputs and second_inputs == Stage1Inputs(
        episode_limit=5, memory_limit=10, filtered_task_tree=second_tree,
    )
