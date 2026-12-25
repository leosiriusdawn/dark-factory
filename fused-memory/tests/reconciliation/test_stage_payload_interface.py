"""The C2 stage interface on stages/base.py::BaseStage: a stage run takes the RunContext,
assemble_payload returns a PayloadResult, and after_report reads it.

Contract: C2 of plans/review-all-s12-reconciliation-run-lifecycle-and-stage-interface-prd.md.
"""

from __future__ import annotations

from datetime import UTC, datetime
from typing import Any
from unittest.mock import AsyncMock, patch

import pytest

from fused_memory.config.schema import ReconciliationConfig
from fused_memory.models.reconciliation import (
    EventSource,
    EventType,
    ReconciliationEvent,
    StageAgentOutcome,
    StageId,
    StageReport,
    Watermark,
)
from fused_memory.models.scope import ProjectId, ProjectRoot, ProjectScope
from fused_memory.reconciliation.cli_stage_runner import STAGE_REPORT_SCHEMA, StageResult
from fused_memory.reconciliation.run_context import PayloadResult, RunContext
from fused_memory.reconciliation.stages.base import BaseStage
from fused_memory.reconciliation.stages.integrity_check import IntegrityCheck
from fused_memory.reconciliation.stages.task_knowledge_sync import TaskKnowledgeSync
from reconciliation.stage_builders import (
    assemble_result,
    build_stage,
    finish_stage,
    mock_stage_deps,
    run_context,
    run_stage,
)

RUNNER = 'fused_memory.reconciliation.stages.base.run_stage_via_cli'


SENTINEL = object()


class _PlainStage(BaseStage):
    """A stage that keeps BaseStage's default after_report; it records its assembly calls."""

    def get_disallowed_tools(self) -> list[str]:
        return []

    def get_system_prompt(self) -> str:
        return 'test prompt'

    def get_report_schema(self) -> dict:
        return STAGE_REPORT_SCHEMA

    async def assemble_payload(self, events, watermark, prior_reports, run) -> PayloadResult[Any]:
        self.assembled = [*getattr(self, 'assembled', []), (events, watermark, prior_reports, run)]
        self.payload = PayloadResult(text='## payload', stats={'probe_stat': 7}, carry=SENTINEL)
        return self.payload


class _Stage(_PlainStage):
    """A stage whose after_report records every call and the report's stats at that moment."""

    async def after_report(
        self, report: StageReport, payload: PayloadResult[Any], run: RunContext, *, events, prior_reports,
    ) -> None:
        self.hooked = [
            *getattr(self, 'hooked', []),
            (report, payload, run, events, prior_reports, dict(report.stats)),
        ]


def _stage(tmp_path, stage_cls: type[_PlainStage] = _Stage, **inputs) -> Any:
    deps = mock_stage_deps()
    deps['journal'].data_dir = tmp_path
    deps['config'] = ReconciliationConfig(enabled=True, explore_codebase_root=str(tmp_path))
    return build_stage(stage_cls, deps, stage_id=StageId.integrity_check, **inputs)


def _event() -> ReconciliationEvent:
    return ReconciliationEvent(
        id='e-1',
        type=EventType.memory_added,
        source=EventSource.agent,
        project_id='test_project',
        timestamp=datetime(2026, 12, 23, tzinfo=UTC),
    )


def _prior() -> StageReport:
    return StageReport(
        stage=StageId.memory_consolidator,
        started_at=datetime(2026, 12, 23, tzinfo=UTC),
        completed_at=datetime(2026, 12, 23, tzinfo=UTC),
    )


class _RaisingReconState:
    def start_report(self, run_id: str, stage: str, project_id: str) -> dict:
        raise RuntimeError('recon_report down')


def _runner() -> AsyncMock:
    return AsyncMock(
        return_value=StageResult(
            success=True, report={'summary': 'ok', 'stats': {}, 'flagged_items': []},
        ),
    )


def _watermark() -> Watermark:
    return Watermark(project_id='test_project')


@pytest.mark.asyncio
async def test_a_run_id_and_model_reach_the_runner_through_the_context(tmp_path):
    stage = _stage(tmp_path)
    runner = _runner()

    with patch(RUNNER, new=runner):
        await run_stage(stage, [], _watermark(), [], run_id='r-ctx', model='opus')

    runner.assert_awaited_once()
    assert runner.await_args_list[-1].kwargs['model'] == 'opus'
    payload = runner.await_args_list[-1].kwargs['payload']
    assert payload.startswith('## payload')
    assert '## Reconciliation Context\nrun_id: r-ctx\n' in payload


@pytest.mark.asyncio
async def test_a_ready_context_reaches_the_runner(tmp_path):
    stage = _stage(tmp_path)
    runner = _runner()

    with patch(RUNNER, new=runner):
        await run_stage(stage, [], _watermark(), [], run=run_context(stage, run_id='r-obj'))

    assert 'run_id: r-obj\n' in runner.await_args_list[-1].kwargs['payload']


@pytest.mark.asyncio
async def test_a_context_for_another_stage_is_refused(tmp_path):
    stage = _stage(tmp_path)
    runner = _runner()

    with patch(RUNNER, new=runner), pytest.raises(ValueError) as refused:
        await run_stage(
            stage, [], _watermark(), [],
            run=run_context(stage, stage_id=StageId.memory_consolidator),
        )

    assert StageId.memory_consolidator.value in str(refused.value)
    assert StageId.integrity_check.value in str(refused.value)
    runner.assert_not_awaited()


@pytest.mark.asyncio
async def test_a_context_for_another_project_is_refused(tmp_path):
    stage = _stage(tmp_path)
    runner = _runner()
    other = ProjectScope(ProjectId('other'), ProjectRoot('/tmp/other'))

    with patch(RUNNER, new=runner), pytest.raises(ValueError) as refused:
        await run_stage(stage, [], _watermark(), [], run=run_context(stage, scope=other))

    assert "'other'" in str(refused.value)
    assert "'test_project'" in str(refused.value)
    runner.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    'wrong',
    [
        pytest.param({'stage_id': StageId.memory_consolidator}, id='another-stage'),
        pytest.param({'scope': ProjectScope(ProjectId('other'), ProjectRoot('/tmp/other'))}, id='another-project'),
    ],
)
async def test_task_knowledge_sync_refuses_a_wrong_context_before_its_briefing_refresh(wrong):
    """Stage 2's pre-agent hook queues tasks, so a refused context must stop the run before it."""
    stage = build_stage(TaskKnowledgeSync, mock_stage_deps())
    refresh = AsyncMock()
    runner = _runner()

    with (
        patch('fused_memory.reconciliation.stages.task_knowledge_sync.run_briefing_refresh', new=refresh),
        patch(RUNNER, new=runner),
        pytest.raises(ValueError, match='runs only under its own context'),
    ):
        await run_stage(stage, [], _watermark(), [], run=run_context(stage, **wrong))

    refresh.assert_not_awaited()
    runner.assert_not_awaited()


# --- the payload / hook contract ---------------------------------------------


@pytest.mark.asyncio
async def test_assemble_payload_gets_the_exact_context_and_the_runner_its_text(tmp_path):
    stage = _stage(tmp_path)
    runner = _runner()
    ctx = run_context(stage, run_id='r-exact')
    events, prior, watermark = [_event()], [_prior()], _watermark()

    with patch(RUNNER, new=runner):
        await run_stage(stage, events, watermark, prior, run=ctx)

    assert len(stage.assembled) == 1
    assembled_events, assembled_watermark, assembled_prior, assembled_run = stage.assembled[0]
    assert (assembled_events, assembled_watermark, assembled_prior) == (events, watermark, prior)
    assert assembled_run is ctx
    payload = runner.await_args_list[-1].kwargs['payload']
    assert payload.startswith('## payload\n\n## Reconciliation Context\nrun_id: r-exact\n')


@pytest.mark.asyncio
async def test_payload_stats_are_merged_before_after_report_sees_the_report(tmp_path):
    stage = _stage(tmp_path)
    ctx = run_context(stage, run_id='r-merge')
    events, prior = [_event()], [_prior()]

    with patch(RUNNER, new=_runner()):
        report = await run_stage(stage, events, _watermark(), prior, run=ctx)

    assert report.stats['probe_stat'] == 7
    assert report.stats['stage3_citations_verified'] == 0
    assert len(stage.hooked) == 1
    hooked_report, hooked_payload, hooked_run, hooked_events, hooked_prior, stats_then = stage.hooked[0]
    assert hooked_report is report
    assert hooked_payload is stage.payload
    assert hooked_payload.carry is SENTINEL
    assert hooked_run is ctx
    assert (list(hooked_events), list(hooked_prior)) == (events, prior)
    assert stats_then['probe_stat'] == 7


@pytest.mark.asyncio
async def test_a_payload_stat_overwrites_the_agents_stat_of_the_same_name(tmp_path):
    """The merge order: the agent's stats first, the payload's stats over them, then after_report."""
    stage = _stage(tmp_path)
    runner = AsyncMock(
        return_value=StageResult(
            success=True, report={'summary': 'ok', 'stats': {'probe_stat': 1}, 'flagged_items': []},
        ),
    )

    with patch(RUNNER, new=runner):
        report = await run_stage(stage, [], _watermark(), [], run_id='r-precedence')

    assert report.stats['probe_stat'] == 7
    assert stage.hooked[0][-1]['probe_stat'] == 7


@pytest.mark.asyncio
async def test_the_short_circuit_still_merges_the_stats_and_runs_the_hook(tmp_path):
    stage = _stage(tmp_path, recon_report_state=_RaisingReconState())
    runner = _runner()

    with patch(RUNNER, new=runner):
        report = await run_stage(stage, [], _watermark(), [], run_id='r-short')

    runner.assert_not_awaited()
    assert report.agent_outcome == StageAgentOutcome.not_launched
    assert report.stats['probe_stat'] == 7
    assert len(stage.hooked) == 1
    assert stage.hooked[0][0] is report


@pytest.mark.asyncio
async def test_the_default_after_report_changes_nothing(tmp_path):
    stage = _stage(tmp_path, _PlainStage)
    flagged = [{'task_id': '7', 'flag_type': 'x', 'description': 'd'}]
    runner = AsyncMock(
        return_value=StageResult(
            success=True, report={'summary': 'ok', 'stats': {'agent_stat': 1}, 'flagged_items': flagged},
        ),
    )

    with patch(RUNNER, new=runner):
        report = await run_stage(stage, [], _watermark(), [], run_id='r-default')

    assert report.items_flagged == flagged
    assert report.stats['agent_stat'] == 1
    assert report.stats['probe_stat'] == 7
    assert {key for key in report.stats if not key.startswith('stage3_')} == {'agent_stat', 'probe_stat'}


@pytest.mark.asyncio
async def test_integrity_check_assembles_a_payload_result_and_post_processes_in_after_report():
    stage = build_stage(IntegrityCheck, mock_stage_deps(), filtered_task_tree=None)

    result = await assemble_result(stage, [], _watermark(), [])

    assert isinstance(result, PayloadResult)
    assert result.text.startswith('## Stage 3: Cross-System Integrity Check')
    assert dict(result.stats) == {}

    empty = StageReport(
        stage=StageId.integrity_check,
        started_at=datetime(2026, 12, 23, tzinfo=UTC),
        completed_at=datetime(2026, 12, 23, tzinfo=UTC),
    )
    report = await finish_stage(stage, empty)

    assert report.stats['phantom_task_creation_findings_dropped'] == 0
    assert report.stats['contamination_ceiling_findings_dropped'] == 0
