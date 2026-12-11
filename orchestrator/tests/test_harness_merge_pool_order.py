"""The harness hands its merge worker the live ``merge_pool`` config and the scheduler's tiers (task 9935).

``merge_pool.order`` reaches the lane only through the config object the harness
builds the worker with, and a request's tier only through the harness's lookup:
a worker given a fresh ``MergePoolConfig`` would stay on ``'arrival'`` and a
reload would reach nothing. So the wiring is checked where it is made, on the
harness's own worker, through its public snapshot, with admission halted so the
pool holds still.
"""

from __future__ import annotations

from pathlib import Path

import pytest
from _live_merge_worker import REAL_GIT_MERGE_RESULT_TIMEOUT
from _poll_responsive import poll_responsive
from _task_verify_integration_rig import Scene, open_scene

from orchestrator.config import apply_reload
from orchestrator.merge_pool_config import MergePoolConfig, MergePoolOrder
from orchestrator.task_priority import TaskPriority

pytestmark = [pytest.mark.asyncio, pytest.mark.usefixtures('code_default_config'), pytest.mark.medium]

_TIERS = {'8': TaskPriority(tier='low'), '9': TaskPriority(tier='high')}
_SUBMITTED = ['8', '9']
_BY_TIER = ['9', '8']


def _scheduler_tier(task_id: str) -> TaskPriority:
    return _TIERS.get(task_id, TaskPriority())


async def _queued_order(
    scene: Scene, monkeypatch: pytest.MonkeyPatch, *, reload_to: MergePoolOrder | None = None,
) -> list[str]:
    """The snapshot's waiting task ids once ``8`` (low) then ``9`` (high) are buffered."""
    monkeypatch.setattr(scene.harness.scheduler, 'task_priority', _scheduler_tier)
    await scene.start_worker()
    try:
        scene.worker.halt_admission('task 9935: hold the pool still')
        for task_id in _SUBMITTED:
            await scene.merge(task_id)
        await poll_responsive(
            lambda: len(scene.worker.unfrozen_suffix()) == len(_SUBMITTED),
            timeout=REAL_GIT_MERGE_RESULT_TIMEOUT, label='both buffered',
        )
        if reload_to is not None:
            fresh = scene.config.model_copy(deep=True)
            fresh.merge_pool.order = reload_to
            apply_reload(scene.config, fresh)
        entries = scene.worker.snapshot()['entries']
    finally:
        await scene.stop_worker()
    return [entry['task_id'] for entry in entries]


@pytest.mark.parametrize(('order', 'expected'), [('priority', _BY_TIER), ('arrival', _SUBMITTED)])
async def test_the_harness_worker_lists_the_pool_in_merge_pool_order(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, order: MergePoolOrder, expected: list[str],
) -> None:
    async with open_scene(tmp_path, monkeypatch, merge_pool=MergePoolConfig(order=order)) as scene:
        assert await _queued_order(scene, monkeypatch) == expected


async def test_a_reload_of_merge_pool_order_reaches_the_harness_worker(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    async with open_scene(tmp_path, monkeypatch, merge_pool=MergePoolConfig(order='arrival')) as scene:
        assert await _queued_order(scene, monkeypatch, reload_to='priority') == _BY_TIER
