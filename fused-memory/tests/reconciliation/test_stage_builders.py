"""The shared stage helper's public seam: build, configure, run and assemble a stage."""

from __future__ import annotations

from datetime import UTC, datetime
from unittest.mock import MagicMock

import pytest

from fused_memory.models.reconciliation import StageId, StageReport, Watermark
from fused_memory.models.scope import ProjectId, ProjectRoot, ProjectScope
from fused_memory.reconciliation.run_context import (
    STAGE_INPUTS_TYPES,
    EscalationEndpoint,
    PayloadResult,
    RunContext,
    Stage1Inputs,
    Stage2Inputs,
    Stage3Inputs,
)
from fused_memory.reconciliation.stages.base import BaseStage
from fused_memory.reconciliation.stages.integrity_check import IntegrityCheck
from fused_memory.reconciliation.stages.memory_consolidator import MemoryConsolidator
from fused_memory.reconciliation.stages.task_knowledge_sync import TaskKnowledgeSync
from fused_memory.reconciliation.task_filter import FilteredTaskTree
from reconciliation.stage_builders import (
    PIPELINE_STAGES,
    assemble,
    assemble_result,
    build_stage,
    finish_stage,
    mock_stage_deps,
    rebuild_stage,
    run_context,
    run_stage,
)


class _RecordingStage(BaseStage):
    """A stage with no PIPELINE_STAGES entry whose ``run`` records how it was called."""

    calls: list[tuple[tuple, dict]]

    async def run(self, *args, **kwargs):
        self.calls = [*getattr(self, 'calls', []), (args, kwargs)]
        return StageReport(
            stage=self.stage_id,
            started_at=datetime.now(UTC),
            completed_at=datetime.now(UTC),
        )


@pytest.mark.parametrize(
    ('stage_cls', 'stage_id'),
    [
        (MemoryConsolidator, StageId.memory_consolidator),
        (TaskKnowledgeSync, StageId.task_knowledge_sync),
        (IntegrityCheck, StageId.integrity_check),
    ],
)
def test_build_stage_derives_the_stage_id_from_the_class(stage_cls, stage_id):
    assert build_stage(stage_cls, mock_stage_deps()).stage_id == stage_id


def test_keyword_inputs_override_the_deps_mapping():
    deps = mock_stage_deps()
    scope = ProjectScope(ProjectId('other'), ProjectRoot('/tmp/other'))

    stage = build_stage(TaskKnowledgeSync, deps, scope=scope)

    assert stage.scope is scope
    assert stage.taskmaster is deps['taskmaster']
    assert stage.memory is deps['memory_service']


def test_a_class_with_no_pipeline_entry_needs_an_explicit_stage_id():
    with pytest.raises(TypeError, match='_RecordingStage'):
        build_stage(_RecordingStage, mock_stage_deps())


def test_an_explicit_stage_id_builds_a_class_with_no_pipeline_entry():
    stage = build_stage(_RecordingStage, mock_stage_deps(), stage_id=StageId.memory_consolidator)

    assert isinstance(stage, _RecordingStage)
    assert stage.stage_id == StageId.memory_consolidator


def test_memory_consolidator_inputs_land_on_its_stage1_inputs():
    tree = FilteredTaskTree()
    findings = [{'finding': 'x'}]

    stage = build_stage(
        MemoryConsolidator, mock_stage_deps(), filtered_task_tree=tree, episode_limit=7, remediation_findings=findings
    )

    assert stage.inputs == Stage1Inputs(filtered_task_tree=tree, episode_limit=7, remediation_findings=findings)


def test_task_knowledge_sync_inputs_land_on_its_stage2_inputs():
    fetched_at = datetime(2026, 12, 1, tzinfo=UTC)

    stage = build_stage(
        TaskKnowledgeSync, mock_stage_deps(), remediation_mode=True, filtered_task_tree_fetched_at=fetched_at
    )

    assert stage.inputs == Stage2Inputs(remediation_mode=True, filtered_task_tree_fetched_at=fetched_at)


def test_integrity_check_input_lands_on_its_stage3_inputs():
    tree = FilteredTaskTree()

    stage = build_stage(IntegrityCheck, mock_stage_deps(), filtered_task_tree=tree)

    assert stage.inputs == Stage3Inputs(filtered_task_tree=tree)


def test_known_projects_reaches_the_constructor():
    known = {'dark_factory': '/home/leo/src/dark-factory', 'reify': '/home/leo/src/reify'}

    stage = build_stage(TaskKnowledgeSync, mock_stage_deps(), known_projects=known)

    assert stage.known_projects == known


def test_escalation_inputs_land_on_the_stage_escalation_endpoint():
    queue = MagicMock()

    stage = build_stage(
        IntegrityCheck, mock_stage_deps(), escalation_url='http://127.0.0.1:9/mcp', escalation_queue=queue
    )

    assert stage.collaborators.escalation == EscalationEndpoint(queue=queue, url='http://127.0.0.1:9/mcp')


def test_build_stage_refuses_another_stage_class_input():
    with pytest.raises(TypeError) as excinfo:
        build_stage(MemoryConsolidator, mock_stage_deps(), remediation_mode=True)

    message = str(excinfo.value)
    assert 'MemoryConsolidator' in message
    assert "'remediation_mode'" in message
    assert 'episode_limit' in message


def test_inputs_and_input_keywords_together_are_refused():
    with pytest.raises(TypeError, match='not both'):
        build_stage(MemoryConsolidator, mock_stage_deps(), inputs=Stage1Inputs(), episode_limit=1)


def test_collaborators_and_collaborator_keywords_together_are_refused():
    stage = build_stage(IntegrityCheck, mock_stage_deps())

    with pytest.raises(TypeError) as excinfo:
        build_stage(
            IntegrityCheck, scope=stage.scope, collaborators=stage.collaborators, escalation_queue=MagicMock(),
        )

    message = str(excinfo.value)
    assert 'pass collaborators= or collaborator keywords' in message
    assert "'escalation_queue'" in message
    assert 'stage input' not in message


def test_rebuild_stage_refuses_an_input_its_stage_does_not_take():
    stage = build_stage(IntegrityCheck, mock_stage_deps())

    with pytest.raises(TypeError) as excinfo:
        rebuild_stage(stage, episode_limit=1)

    message = str(excinfo.value)
    assert 'IntegrityCheck' in message
    assert "'episode_limit'" in message
    assert 'filtered_task_tree' in message


def test_rebuild_stage_builds_a_new_stage_over_the_same_collaborators_with_changed_inputs():
    stage = build_stage(MemoryConsolidator, mock_stage_deps(), episode_limit=5, memory_limit=10)

    rebuilt = rebuild_stage(stage, episode_limit=0)

    assert rebuilt is not stage
    assert type(rebuilt) is MemoryConsolidator
    assert rebuilt.collaborators is stage.collaborators
    assert rebuilt.scope is stage.scope
    assert rebuilt.inputs == Stage1Inputs(episode_limit=0, memory_limit=10)
    assert stage.inputs == Stage1Inputs(episode_limit=5, memory_limit=10)


@pytest.mark.parametrize(('stage_cls', 'stage_id'), list(PIPELINE_STAGES.items()))
def test_each_pipeline_class_takes_the_inputs_type_of_its_stage_id(stage_cls, stage_id):
    assert type(build_stage(stage_cls, mock_stage_deps()).inputs) is STAGE_INPUTS_TYPES[stage_id]


@pytest.mark.asyncio
async def test_run_stage_forwards_the_production_harness_call_shape():
    stage = build_stage(_RecordingStage, mock_stage_deps(), stage_id=StageId.memory_consolidator)
    watermark = Watermark(project_id='test_project')

    report = await run_stage(stage, [], watermark, [], run_id='r-1')
    await run_stage(stage, [], watermark, [], run_id='r-2', model='opus')

    assert report.stage == StageId.memory_consolidator
    assert [(args[:3], kwargs) for args, kwargs in stage.calls] == [(([], watermark, []), {})] * 2
    contexts = [args[3] for args, _ in stage.calls]
    assert all(isinstance(ctx, RunContext) for ctx in contexts)
    assert [(ctx.run_id, ctx.model, ctx.stage) for ctx in contexts] == [
        ('r-1', None, StageId.memory_consolidator),
        ('r-2', 'opus', StageId.memory_consolidator),
    ]


@pytest.mark.asyncio
async def test_finish_stage_hands_the_report_through_the_stages_post_processing():
    stage = build_stage(IntegrityCheck, mock_stage_deps(), filtered_task_tree=None)
    canned = StageReport(
        stage=StageId.integrity_check,
        started_at=datetime(2026, 1, 1, tzinfo=UTC),
        completed_at=datetime(2026, 1, 1, tzinfo=UTC),
        items_flagged=[],
        stats={},
    )

    report = await finish_stage(stage, canned)

    assert report is canned
    assert report.stats['phantom_task_creation_findings_dropped'] == 0


def _assembly_deps() -> dict:
    deps = mock_stage_deps()
    deps['taskmaster'].get_tasks.return_value = {'tasks': []}
    deps['memory_service'].get_episodes.return_value = []
    deps['memory_service'].mem0.get_all.return_value = {'results': []}
    deps['memory_service'].get_status.return_value = {}
    deps['memory_service'].earliest_unfinished_graphiti_write_start = MagicMock(return_value=None)
    return deps


def _assembly_stage(stage_cls: type[BaseStage]) -> BaseStage:
    # Stage 1 refuses to assemble until the harness has set its fetch limits.
    limits = {'episode_limit': 5, 'memory_limit': 5} if stage_cls is MemoryConsolidator else {}
    return build_stage(stage_cls, _assembly_deps(), **limits)


@pytest.mark.asyncio
@pytest.mark.parametrize('stage_cls', [MemoryConsolidator, TaskKnowledgeSync, IntegrityCheck])
async def test_assemble_returns_the_payload_text_without_a_run_id(stage_cls):
    stage = _assembly_stage(stage_cls)

    payload = await assemble(stage, [], Watermark(project_id='test_project'), [])

    assert isinstance(payload, str)
    assert payload.startswith('## ')


@pytest.mark.asyncio
@pytest.mark.parametrize('stage_cls', [MemoryConsolidator, TaskKnowledgeSync, IntegrityCheck])
async def test_assemble_result_returns_the_payload_result(stage_cls):
    stage = _assembly_stage(stage_cls)

    result = await assemble_result(stage, [], Watermark(project_id='test_project'), [])

    assert isinstance(result, PayloadResult)
    assert result.text.startswith('## ')


@pytest.mark.asyncio
async def test_assemble_without_a_run_id_assembles_under_the_test_run_id():
    deps = _assembly_deps()
    stage = build_stage(TaskKnowledgeSync, deps)

    await assemble(stage, [], Watermark(project_id='test_project'), [])

    deps['journal'].get_run.assert_awaited_with('test-run')


@pytest.mark.asyncio
@pytest.mark.parametrize('helper', [assemble, assemble_result])
async def test_assembly_refuses_both_a_run_id_and_a_run(helper):
    """The assembly half of the seam refuses what run_stage refuses: a run_id it would ignore."""
    stage = build_stage(TaskKnowledgeSync, _assembly_deps())

    with pytest.raises(TypeError, match='exactly one of run_id= or run='):
        await helper(
            stage, [], Watermark(project_id='test_project'), [],
            run_id='asked-for', run=run_context(stage, run_id='given'),
        )
