"""The C2 stage interface on stages/base.py::BaseStage: a stage run takes the RunContext.

Contract: C2 of plans/review-all-s12-reconciliation-run-lifecycle-and-stage-interface-prd.md.
"""

from __future__ import annotations

from unittest.mock import AsyncMock, patch

import pytest

from fused_memory.config.schema import ReconciliationConfig
from fused_memory.models.reconciliation import StageId, Watermark
from fused_memory.models.scope import ProjectId, ProjectRoot, ProjectScope
from fused_memory.reconciliation.cli_stage_runner import STAGE_REPORT_SCHEMA, StageResult
from fused_memory.reconciliation.stages.base import BaseStage
from reconciliation.stage_builders import build_stage, mock_stage_deps, run_context, run_stage

RUNNER = 'fused_memory.reconciliation.stages.base.run_stage_via_cli'


class _Stage(BaseStage):
    def get_disallowed_tools(self) -> list[str]:
        return []

    def get_system_prompt(self) -> str:
        return 'test prompt'

    def get_report_schema(self) -> dict:
        return STAGE_REPORT_SCHEMA

    async def assemble_payload(self, events, watermark, prior_reports) -> str:
        return '## payload'


def _stage(tmp_path) -> _Stage:
    deps = mock_stage_deps()
    deps['journal'].data_dir = tmp_path
    deps['config'] = ReconciliationConfig(enabled=True, explore_codebase_root=str(tmp_path))
    return build_stage(_Stage, deps, stage_id=StageId.integrity_check)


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
