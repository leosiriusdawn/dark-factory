"""Harness._maybe_write_digest's task-spend-by-outcome wiring (task 8265).

The harness hands the digest its live task-status reader, so a merge-deferred
row whose task later landed counts as landed spend, not discarded spend.
"""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from pathlib import Path
from unittest.mock import AsyncMock

import pytest
from _harness_mock_rig import make_harness_with_mocks

from orchestrator.config import OrchestratorConfig
from orchestrator.harness import Harness, TaskReport
from orchestrator.run_store import RunStore
from orchestrator.workflow import WorkflowOutcome
from orchestrator.workflow_types import SHUTDOWN_DRAIN_CANCEL_REASON

pytestmark = pytest.mark.medium


def _ago(minutes: int) -> str:
    return (datetime.now(UTC) - timedelta(minutes=minutes)).isoformat()


async def _harness(tmp_path: Path, cost_store_factory) -> Harness:
    harness, _, _ = make_harness_with_mocks(tmp_path)
    harness.config = OrchestratorConfig(
        project_root=tmp_path,
        digest_dir=str(tmp_path / 'digests'),
        digest_every_n_escalations=1,
        digest_ewa_threshold=999.0,
    )
    harness.cost_store = await cost_store_factory()
    harness._escalation_event_count = 1
    harness._last_digest_event_count = 0
    harness._escalation_submit_count = 1
    harness._last_digest_submit_count = 0
    return harness


def _seed_task_results(harness: Harness) -> None:
    """Three rows in production's shared runs.db: $2 landed, $1 drained, $1 merge-deferred."""
    assert harness.event_store is not None
    store = RunStore(harness.event_store.db_path)
    store.start_run('run-test-0001', 'dark_factory', _ago(60))
    for report in (
        TaskReport(task_id='d1', title='d1', outcome=WorkflowOutcome.DONE, cost_usd=2.0),
        TaskReport(
            task_id='r1', title='r1', outcome=WorkflowOutcome.CANCELLED, cost_usd=1.0,
            block_reason=SHUTDOWN_DRAIN_CANCEL_REASON,
        ),
        TaskReport(task_id='md', title='md', outcome=WorkflowOutcome.MERGE_DEFERRED, cost_usd=1.0),
    ):
        report.completed_at = _ago(5)
        store.save_task_result('run-test-0001', report, 'dark_factory')


def _written_digest(tmp_path: Path) -> str:
    files = sorted((tmp_path / 'digests').glob('digest-*.md'))
    assert len(files) == 1, files
    return files[0].read_text()


def _section(markdown: str, heading: str) -> str:
    return markdown.split(f'{heading}\n', 1)[1].split('\n## ', 1)[0]


class TestHarnessDigestTaskSpend:
    @pytest.mark.asyncio
    async def test_a_merge_deferred_task_that_landed_is_not_discarded_spend(
        self, tmp_path: Path, _cost_store_factory, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        harness = await _harness(tmp_path, _cost_store_factory)
        _seed_task_results(harness)
        get_statuses = AsyncMock(return_value=({'md': 'done'}, None))
        monkeypatch.setattr(harness.scheduler, 'get_statuses', get_statuses)

        await harness._maybe_write_digest()

        lines = _section(_written_digest(tmp_path), '## Task spend by outcome').splitlines()
        assert '  - restart overhead: $1.00 (25.0%)' in lines
        assert '  - merge-deferred-then-landed: $1.00 (25.0%)' in lines
        assert '  - discarded: $0.00 (0.0%)' in lines
        get_statuses.assert_awaited_once_with(['md'])
