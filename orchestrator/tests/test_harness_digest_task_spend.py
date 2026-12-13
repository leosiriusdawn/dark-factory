"""Harness._maybe_write_digest's task-spend-by-outcome wiring (task 8265).

The harness hands the digest its live task-status reader, so a merge-deferred
row whose task later landed counts as landed spend, not discarded spend.
"""

from __future__ import annotations

from pathlib import Path
from unittest.mock import AsyncMock

import pytest
from _harness_digest_rig import ago, digest_ready_harness, digest_section, written_digest

from orchestrator.harness import Harness
from orchestrator.run_reports import TaskReport
from orchestrator.run_store import RunStore
from orchestrator.workflow import WorkflowOutcome
from orchestrator.workflow_types import SHUTDOWN_DRAIN_CANCEL_REASON

pytestmark = pytest.mark.medium


def _seed_task_results(harness: Harness) -> None:
    """Three rows in production's shared runs.db: $2 done, $1 drained, $1 merge-deferred."""
    assert harness.event_store is not None
    store = RunStore(harness.event_store.db_path)
    store.start_run('run-test-0001', 'dark_factory', ago(60))
    for report in (
        TaskReport(task_id='d1', title='d1', outcome=WorkflowOutcome.DONE, cost_usd=2.0),
        TaskReport(
            task_id='r1', title='r1', outcome=WorkflowOutcome.CANCELLED, cost_usd=1.0,
            block_reason=SHUTDOWN_DRAIN_CANCEL_REASON,
        ),
        TaskReport(task_id='md', title='md', outcome=WorkflowOutcome.MERGE_DEFERRED, cost_usd=1.0),
    ):
        report.completed_at = ago(5)
        store.save_task_result('run-test-0001', report, 'dark_factory')


class TestHarnessDigestTaskSpend:
    @pytest.mark.asyncio
    async def test_a_merge_deferred_task_that_landed_is_not_discarded_spend(
        self, tmp_path: Path, _cost_store_factory, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        harness = await digest_ready_harness(tmp_path, _cost_store_factory)
        _seed_task_results(harness)
        get_statuses = AsyncMock(return_value=({'md': 'done'}, None))
        monkeypatch.setattr(harness.scheduler, 'get_statuses', get_statuses)

        await harness._maybe_write_digest()

        lines = digest_section(written_digest(tmp_path), '## Task spend by outcome').splitlines()
        assert any(
            line.startswith('- Landed overall') and line.endswith(': $3.00 (75.0%)')
            for line in lines
        ), lines
        assert '  - restart overhead: $1.00 (25.0%)' in lines
        assert '  - merge-deferred-then-landed: $1.00 (25.0%)' in lines
        assert '  - discarded: $0.00 (0.0%)' in lines
        get_statuses.assert_awaited_once_with(['md'])
