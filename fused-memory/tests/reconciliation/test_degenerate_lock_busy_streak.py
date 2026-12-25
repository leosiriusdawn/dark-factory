"""The degenerate sweep's per-project lock-busy streak (task 9203, INV-4, row 15b).

Stage instances are rebuilt every cycle, so the streak lives in the harness
and is injected into each cycle's MemoryConsolidator. A project whose sweep
is skipped for a busy identity lock DEGENERATE_LOCK_BUSY_STREAK_THRESHOLD
cycles running files one L1 escalation.
"""

from __future__ import annotations

from datetime import UTC, datetime
from pathlib import Path
from unittest.mock import AsyncMock

import pytest
from escalation.queue import EscalationQueue
from shared.streak import KeyedStreaks

from fused_memory.backends.identity_lock import IdentityLockBusy
from fused_memory.models.reconciliation import StageId, StageReport
from fused_memory.reconciliation.degenerate_task_node_sweep import (
    DEGENERATE_LOCK_BUSY_STREAK_THRESHOLD,
)
from fused_memory.reconciliation.stages import memory_consolidator as consolidator_module
from fused_memory.reconciliation.stages.memory_consolidator import MemoryConsolidator
from fused_memory.reconciliation.task_filter import FilteredTaskTree
from reconciliation.consolidator_fixtures import make_consolidator
from reconciliation.harness_fixtures import (
    make_harness_config,
    make_memory_service,
    open_harness,
    stub_stage_runs,
)
from reconciliation.stage_builders import PinnedStages

_PROJECT = 'reify'
_CATEGORY = 'reconciliation_degenerate_sweep_lock_busy'


def _report() -> StageReport:
    now = datetime.now(UTC)
    return StageReport(
        stage=StageId.memory_consolidator, started_at=now, completed_at=now,
        items_flagged=[], stats={},
    )


def _cycle_stage(
    streaks: KeyedStreaks[str], queue: EscalationQueue, *, delete_entity: AsyncMock,
) -> MemoryConsolidator:
    """One cycle's fresh stage whose memory surface reports one edgeless 'tasks 42' node."""
    stage = make_consolidator(
        project_root='/tmp/reify',
        project_id=_PROJECT,
        degenerate_lock_busy_streaks=streaks,
        filtered_task_tree=FilteredTaskTree(done_tasks=[{'id': 42}]),
        escalation_queue=queue,
    )
    stage.memory.find_duplicate_entity_nodes = AsyncMock(
        return_value=[{'uuid': 'node-42', 'created_at': 100, 'edge_count': 0}],
    )
    stage.memory.delete_entity = delete_entity
    return stage


def _lock_busy() -> AsyncMock:
    return AsyncMock(side_effect=IdentityLockBusy(_PROJECT, 0.01, holder_pid=4242))


def _filings(queue: EscalationQueue) -> list:
    return [e for e in queue.get_by_task(_PROJECT) if e.category == _CATEGORY]


async def _run_cycle(stage: MemoryConsolidator, run_id: str) -> StageReport:
    report = _report()
    await stage._run_graph_sweeps(report, run_id)
    return report


@pytest.fixture
def queue(tmp_path: Path) -> EscalationQueue:
    return EscalationQueue(tmp_path / 'esc')


@pytest.fixture
def streaks() -> KeyedStreaks[str]:
    return KeyedStreaks(threshold=DEGENERATE_LOCK_BUSY_STREAK_THRESHOLD)


class TestLockBusyStreak:
    @pytest.mark.asyncio
    async def test_the_report_publishes_lock_busy_and_refused_counts(self, streaks, queue):
        stage = _cycle_stage(streaks, queue, delete_entity=_lock_busy())

        report = await _run_cycle(stage, 'run-1')

        assert report.stats['degenerate_task_nodes_lock_busy_skipped'] == 1
        assert report.stats['degenerate_task_nodes_refused'] == 0

    @pytest.mark.asyncio
    async def test_threshold_many_lock_busy_cycles_file_exactly_one_escalation(self, streaks, queue):
        for cycle in range(DEGENERATE_LOCK_BUSY_STREAK_THRESHOLD - 1):
            await _run_cycle(_cycle_stage(streaks, queue, delete_entity=_lock_busy()), f'run-{cycle}')
        assert _filings(queue) == []

        await _run_cycle(_cycle_stage(streaks, queue, delete_entity=_lock_busy()), 'run-last')
        await _run_cycle(_cycle_stage(streaks, queue, delete_entity=_lock_busy()), 'run-after')

        filed = _filings(queue)
        assert len(filed) == 1
        assert filed[0].task_id == _PROJECT
        assert filed[0].level == 1

    @pytest.mark.asyncio
    async def test_a_cycle_with_no_lock_busy_skip_resets_the_streak(self, streaks, queue):
        for cycle in range(DEGENERATE_LOCK_BUSY_STREAK_THRESHOLD - 1):
            await _run_cycle(_cycle_stage(streaks, queue, delete_entity=_lock_busy()), f'run-{cycle}')

        await _run_cycle(_cycle_stage(streaks, queue, delete_entity=AsyncMock()), 'run-clean')
        assert streaks.count(_PROJECT) == 0

        for cycle in range(DEGENERATE_LOCK_BUSY_STREAK_THRESHOLD - 1):
            await _run_cycle(_cycle_stage(streaks, queue, delete_entity=_lock_busy()), f'run-b{cycle}')
        assert _filings(queue) == []

    @pytest.mark.asyncio
    async def test_a_sweep_that_raised_does_not_advance_the_streak(self, streaks, queue):
        stage = _cycle_stage(streaks, queue, delete_entity=_lock_busy())
        streaks.failure(_PROJECT)

        async def raising_sweep(*_args, **_kwargs):
            raise RuntimeError('sweep blew up')

        with pytest.MonkeyPatch.context() as mp:
            mp.setattr(consolidator_module, 'sweep_degenerate_task_nodes', raising_sweep)
            report = await _run_cycle(stage, 'run-raised')

        assert 'degenerate_task_nodes_lock_busy_skipped' not in report.stats
        assert streaks.count(_PROJECT) == 1


@pytest.mark.asyncio
async def test_every_cycles_consolidator_shares_the_harness_streak(tmp_path: Path, monkeypatch):
    async def fake_run(self, events, watermark, prior_reports, run) -> StageReport:
        now = datetime.now(UTC)
        return StageReport(stage=self.stage_id, started_at=now, completed_at=now)

    stub_stage_runs(monkeypatch, fake_run)
    stages = PinnedStages()
    taskmaster = AsyncMock()
    taskmaster.get_tasks = AsyncMock(return_value={'tasks': []})
    async with open_harness(
        tmp_path,
        taskmaster=taskmaster,
        memory_service=make_memory_service(),
        config=make_harness_config(judge_enabled=False),
        known_projects={_PROJECT: '/tmp/reify'},
        stage_factory=stages,
    ) as harness:
        await harness.run_full_cycle(_PROJECT, 'first')
        await harness.run_full_cycle(_PROJECT, 'second')
    first, second = (build.stages[0] for build in stages.builds)

    assert isinstance(first, MemoryConsolidator) and isinstance(second, MemoryConsolidator)
    streaks = first.collaborators.degenerate_lock_busy_streaks
    assert streaks is second.collaborators.degenerate_lock_busy_streaks
    assert streaks.count(_PROJECT) == 0
