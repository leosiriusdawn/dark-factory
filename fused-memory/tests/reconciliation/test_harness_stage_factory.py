"""The harness builds each run's stages through its injected stage factory (task 9803, S12 γ2).

Contract C2 of plans/review-all-s12-reconciliation-run-lifecycle-and-stage-interface-prd.md:
``drive`` hands the factory the run's collaborators, its scope and the inputs
it read for each stage, so a stage never has a value assigned after it is built.
"""

from __future__ import annotations

import dataclasses
from collections.abc import Sequence
from datetime import UTC, datetime
from types import MappingProxyType
from typing import Any
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from escalation.queue import EscalationQueue

from fused_memory.config.schema import FusedMemoryConfig, ServerConfig
from fused_memory.models.reconciliation import AssembledPayload, RunStatus, StageId, StageReport
from fused_memory.models.scope import ProjectScope
from fused_memory.reconciliation.harness import ReconciliationHarness, build_pipeline_stages
from fused_memory.reconciliation.run_context import (
    EscalationEndpoint,
    PipelineInputs,
    RunKind,
    StageCollaborators,
    TierConfig,
)
from fused_memory.reconciliation.stages.base import BaseStage
from fused_memory.reconciliation.task_filter import FilteredTaskTree, cross_verify_task_counts
from fused_memory.services.overreach_shadow import OverreachFlagPage
from reconciliation.harness_fixtures import (
    make_memory_service,
    make_reconciliation_config,
    open_harness,
    stub_stage_runs,
)

# The remediation pass reads git (the live-workflow gate), which is medium.
pytestmark = pytest.mark.medium

PROJECT = 'proj'
PROJECT_ROOT = '/tmp/test-project'
RECON_REPORT_PORT = 9123
TIER = TierConfig(model='sonnet', episode_limit=7, memory_limit=11)
ACTIONABLE = {
    'description': 'Stale edge: uses_framework→React on proj',
    'severity': 'moderate',
    'actionable': True,
    'category': 'memory_stale',
    'affected_ids': ['edge-abc123'],
    'suggested_action': 'Delete stale edge',
}
PRIOR_S3 = [{'description': 'prior finding', 'category': 'memory_stale'}]
STATUSES = {'1': 'pending'}
STATUS_CORRECTION = {'record': 'status-correction'}
QUEUE_HEALTH = {'record': 'graphiti-queue'}
INDEX_HEALTH = {'record': 'index-health'}


@dataclasses.dataclass(frozen=True)
class _Build:
    collaborators: StageCollaborators
    scope: ProjectScope
    inputs: PipelineInputs


class _RecordingFactory:
    """Delegates to the default factory and records every call."""

    def __init__(self) -> None:
        self.builds: list[_Build] = []

    def __call__(
        self, collaborators: StageCollaborators, scope: ProjectScope, inputs: PipelineInputs,
    ) -> Sequence[BaseStage]:
        self.builds.append(_Build(collaborators, scope, inputs))
        return build_pipeline_stages(collaborators, scope, inputs)


class _OneShadowPage:
    def __init__(self) -> None:
        self.page = OverreachFlagPage(graph=PROJECT, flags=(), omitted=0)

    async def overreach_flag_page(self, graph: str, limit: int) -> OverreachFlagPage:
        return self.page

    async def acknowledge(self, page: OverreachFlagPage) -> None:
        return None


def _taskmaster() -> AsyncMock:
    taskmaster = AsyncMock()
    taskmaster.get_tasks = AsyncMock(return_value={
        'tasks': [{'id': 1, 'title': 'seeded task', 'status': 'pending', 'priority': 'high'}],
    })
    return taskmaster


def _stub_runs(monkeypatch, *, flag_in_full_runs: bool) -> None:
    async def fake_run(self, events, watermark, prior_reports, run) -> StageReport:
        now = datetime.now(UTC)
        flagged = (
            [dict(ACTIONABLE)]
            if flag_in_full_runs and self.stage_id is StageId.integrity_check
            and run.kind is not RunKind.REMEDIATION
            else []
        )
        return StageReport(stage=self.stage_id, started_at=now, completed_at=now, items_flagged=flagged)

    stub_stage_runs(monkeypatch, fake_run)


def _seed_prologue(harness: ReconciliationHarness):
    """Make every pipeline-prologue read return a distinguishable value."""
    return patch.multiple(
        harness,
        _get_prior_s3_findings=AsyncMock(return_value=PRIOR_S3),
        _fetch_task_count_census=AsyncMock(return_value=STATUSES),
        _reconcile_status_correction=AsyncMock(return_value=STATUS_CORRECTION),
        _check_graphiti_queue_health=AsyncMock(return_value=QUEUE_HEALTH),
        _detect_index_drift=AsyncMock(return_value=INDEX_HEALTH),
    )


def _config() -> FusedMemoryConfig:
    return FusedMemoryConfig(
        reconciliation=make_reconciliation_config(judge_enabled=False),
        server=ServerConfig(recon_report_port=RECON_REPORT_PORT),
    )


def _harness_kwargs(factory, **overrides) -> dict[str, Any]:
    return {
        'taskmaster': _taskmaster(),
        'config': _config(),
        'known_projects': {PROJECT: PROJECT_ROOT},
        'stage_factory': factory,
        **overrides,
    }


# --- how often, and with which scope -----------------------------------------


@pytest.mark.asyncio
async def test_a_full_run_builds_its_stages_once_with_the_runs_scope(tmp_path, monkeypatch):
    _stub_runs(monkeypatch, flag_in_full_runs=False)
    factory = _RecordingFactory()
    async with open_harness(tmp_path, **_harness_kwargs(factory)) as harness:
        run = await harness.run_full_cycle(PROJECT, 'test-trigger', tier=TIER)
    assert run.status == RunStatus.completed
    assert len(factory.builds) == 1
    assert factory.builds[0].scope.project_id == PROJECT
    assert str(factory.builds[0].scope.project_root) == PROJECT_ROOT


@pytest.mark.asyncio
async def test_a_remediation_pass_builds_its_own_stages(tmp_path, monkeypatch):
    _stub_runs(monkeypatch, flag_in_full_runs=True)
    factory = _RecordingFactory()
    async with open_harness(tmp_path, **_harness_kwargs(factory)) as harness:
        await harness.run_full_cycle(PROJECT, 'test-trigger', tier=TIER)
    assert len(factory.builds) == 2
    assert factory.builds[1].scope == factory.builds[0].scope


# --- the collaborators --------------------------------------------------------


@pytest.mark.asyncio
async def test_the_collaborators_are_the_harnesss_own(tmp_path, monkeypatch):
    _stub_runs(monkeypatch, flag_in_full_runs=True)
    factory = _RecordingFactory()
    report_state = object()
    cost_store = MagicMock(name='cost_store')
    queue = EscalationQueue(tmp_path / 'esc')
    kwargs = _harness_kwargs(
        factory,
        recon_report_state=report_state, cost_store=cost_store, escalation_queue=queue,
    )
    async with open_harness(tmp_path, **kwargs) as harness:
        await harness.run_full_cycle(PROJECT, 'test-trigger', tier=TIER)
        collaborators = factory.builds[0].collaborators
        assert collaborators.memory is harness.memory
        assert collaborators.tasks is harness.taskmaster
        assert collaborators.journal is harness.journal
        assert collaborators.config is harness.config
        assert collaborators.usage_gate is harness.usage_gate
    assert collaborators.cost_store is cost_store
    assert collaborators.known_projects == {PROJECT: PROJECT_ROOT}
    assert isinstance(collaborators.known_projects, MappingProxyType)
    projects: Any = collaborators.known_projects
    with pytest.raises(TypeError):
        projects['other'] = '/tmp/other'
    assert collaborators.recon_report.port == RECON_REPORT_PORT
    assert collaborators.recon_report.state is report_state
    assert collaborators.escalation == EscalationEndpoint(queue=queue, url=None)
    streaks = {id(build.collaborators.degenerate_lock_busy_streaks) for build in factory.builds}
    assert len(factory.builds) == 2 and len(streaks) == 1


@pytest.mark.asyncio
async def test_a_harness_without_a_queue_hands_no_escalation_endpoint(tmp_path, monkeypatch):
    _stub_runs(monkeypatch, flag_in_full_runs=False)
    factory = _RecordingFactory()
    async with open_harness(tmp_path, **_harness_kwargs(factory)) as harness:
        await harness.run_full_cycle(PROJECT, 'test-trigger', tier=TIER)
    assert factory.builds[0].collaborators.escalation is None


@pytest.mark.asyncio
async def test_runs_after_the_escalation_server_starts_carry_its_url(tmp_path, monkeypatch):
    _stub_runs(monkeypatch, flag_in_full_runs=False)
    factory = _RecordingFactory()
    queue = MagicMock(queue_dir=tmp_path / 'esc')
    async with open_harness(tmp_path, **_harness_kwargs(factory, escalation_queue=queue)) as harness:
        await harness.run_full_cycle(PROJECT, 'before-start', tier=TIER)
        with (
            patch('fused_memory.reconciliation.harness.create_escalation_server', return_value=MagicMock()),
            patch(
                'fused_memory.reconciliation.harness.EmbeddedUvicornServer',
                return_value=MagicMock(serve=AsyncMock()),
            ),
            patch('fused_memory.reconciliation.harness._sleep', AsyncMock()),
            patch('fused_memory.reconciliation.harness.HAS_ESCALATION', True),
        ):
            try:
                await harness._start_escalation_server()
                await harness.run_full_cycle(PROJECT, 'after-start', tier=TIER)
            finally:
                await harness._stop_escalation_server()
    config = harness.config
    before, after = (build.collaborators.escalation for build in factory.builds)
    assert before == EscalationEndpoint(queue=queue, url=None)
    assert after == EscalationEndpoint(
        queue=queue, url=f'http://{config.escalation_host}:{config.escalation_port}/mcp',
    )


# --- the inputs ---------------------------------------------------------------


async def _full_then_remediation(tmp_path, monkeypatch) -> tuple[_RecordingFactory, _OneShadowPage]:
    _stub_runs(monkeypatch, flag_in_full_runs=True)
    factory = _RecordingFactory()
    shadow = _OneShadowPage()
    memory = make_memory_service()
    memory.overreach_shadow = shadow
    async with open_harness(tmp_path, **_harness_kwargs(factory, memory_service=memory)) as harness:
        with _seed_prologue(harness):
            await harness.run_full_cycle(PROJECT, 'test-trigger', tier=TIER)
    assert len(factory.builds) == 2
    return factory, shadow


@pytest.mark.asyncio
async def test_a_full_runs_inputs_carry_what_its_prologue_read(tmp_path, monkeypatch):
    before = datetime.now(UTC)
    factory, shadow = await _full_then_remediation(tmp_path, monkeypatch)
    inputs = factory.builds[0].inputs
    stage1, stage2, stage3 = inputs.stage1, inputs.stage2, inputs.stage3

    assert (stage1.episode_limit, stage1.memory_limit) == (TIER.episode_limit, TIER.memory_limit)
    assert list(stage1.prior_s3_findings or ()) == PRIOR_S3
    assert stage1.status_correction_reconciliation == STATUS_CORRECTION
    assert stage1.graphiti_queue_health == QUEUE_HEALTH
    assert stage1.index_health == INDEX_HEALTH
    assert stage1.overreach_flags is shadow.page
    assert stage1.remediation_findings is None
    assert stage1.assembled_payload is None

    tree = stage1.filtered_task_tree
    assert isinstance(tree, FilteredTaskTree)
    assert [task['id'] for task in tree.active_tasks] == [1]
    assert stage1.task_count_verification == cross_verify_task_counts(tree, STATUSES)
    read_at = stage1.filtered_task_tree_fetched_at
    assert read_at is not None and before <= read_at <= datetime.now(UTC)

    assert stage2.filtered_task_tree is tree
    assert stage2.filtered_task_tree_fetched_at == read_at
    assert stage2.remediation_mode is False
    assert stage3.filtered_task_tree is tree


@pytest.mark.asyncio
async def test_a_remediation_passs_inputs_carry_its_findings_and_tree_only(tmp_path, monkeypatch):
    factory, _ = await _full_then_remediation(tmp_path, monkeypatch)
    parent, remediation = factory.builds[0].inputs, factory.builds[1].inputs
    stage1 = remediation.stage1

    assert [f['description'] for f in stage1.remediation_findings or ()] == [ACTIONABLE['description']]
    assert (stage1.episode_limit, stage1.memory_limit) == (TIER.episode_limit, TIER.memory_limit)
    assert stage1.filtered_task_tree is parent.stage1.filtered_task_tree
    assert stage1.filtered_task_tree_fetched_at == parent.stage1.filtered_task_tree_fetched_at
    for absent in (
        'prior_s3_findings', 'task_count_verification', 'graphiti_queue_health',
        'index_health', 'status_correction_reconciliation', 'overreach_flags', 'assembled_payload',
    ):
        assert getattr(stage1, absent) is None, absent

    assert remediation.stage2.remediation_mode is True
    assert remediation.stage2.filtered_task_tree is parent.stage1.filtered_task_tree
    assert remediation.stage3.filtered_task_tree is None


@pytest.mark.asyncio
async def test_a_backlog_chunks_assembled_payload_reaches_stage_1(tmp_path, monkeypatch):
    _stub_runs(monkeypatch, flag_in_full_runs=False)
    factory = _RecordingFactory()
    payload = AssembledPayload(events=[], context_items={})
    async with open_harness(tmp_path, **_harness_kwargs(factory)) as harness:
        await harness.run_full_cycle(
            PROJECT, 'test-trigger', tier=TIER, events=[], assembled_payload=payload,
        )
    assert factory.builds[0].inputs.stage1.assembled_payload is payload
