"""The harness gives its scheduler the project's resume record and tells it when shutdown begins (task 13855).

plans/resume-interrupted-tasks-prd.md section 5.1: a release made while the
process shuts down keeps the task's row, and the one shutdown signal is
``Harness._draining``, set before any workflow is cancelled; the scheduler is
told in the same step.
"""

from __future__ import annotations

from pathlib import Path
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from _dry_run_harness import dry_run_harness
from shared.project_layout import resume_record_db

from orchestrator.config import OrchestratorConfig
from orchestrator.harness import Harness
from orchestrator.resume_record import ResumeRecord

pytestmark = pytest.mark.medium


@pytest.mark.asyncio
async def test_the_drain_tells_the_scheduler_before_any_workflow_is_cancelled(
    tmp_path: Path, mock_orch_config: MagicMock, monkeypatch: pytest.MonkeyPatch,
) -> None:
    mock_orch_config.fused_memory.project_id = 'test'
    h = dry_run_harness(mock_orch_config, tmp_path, monkeypatch)
    order: list[str] = []
    draining_when_told: list[bool] = []

    def note_shutting_down() -> None:
        order.append('note_shutting_down')
        draining_when_told.append(h.draining)

    drain = h._drain_live_workflows

    async def recorded_drain() -> None:
        order.append('drain')
        await drain()

    h.scheduler.finish_startup = MagicMock(side_effect=lambda: order.append('finish_startup'))
    h.scheduler.flush_state_snapshot = AsyncMock(side_effect=lambda: order.append('flush'))
    h.scheduler.note_shutting_down = MagicMock(side_effect=note_shutting_down)
    monkeypatch.setattr(h, '_drain_live_workflows', recorded_drain)

    await h.run(dry_run=True)

    h.scheduler.note_shutting_down.assert_called_once_with()
    assert draining_when_told == [True]
    told = order.index('note_shutting_down')
    assert order.index('finish_startup') < told < order.index('drain'), order
    assert order[-1] == 'flush' and told < len(order) - 1, order


def test_the_harness_builds_its_scheduler_over_the_projects_resume_record(
    tmp_path: Path,
) -> None:
    with patch('orchestrator.harness.Scheduler') as scheduler_cls:
        Harness(OrchestratorConfig(project_root=tmp_path))

    record = scheduler_cls.call_args.kwargs['resume_record']
    assert isinstance(record, ResumeRecord)
    assert record.db_path == resume_record_db(tmp_path)
