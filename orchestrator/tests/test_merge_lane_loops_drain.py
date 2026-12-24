"""The merge lane's heartbeat and reprobe tasks end within a bound however the lane is shut down (task 5817).

run()'s exit and stop() both end those two tasks. Each must survive a task
that absorbs its first cancel, as a loop cancelled between spawning a child
and connecting its pipes does: a single cancel followed by an unbounded await
never returns. Whichever of the two gets there first, the wedge is logged,
naming the task.

The lane is shut down from its own task, bounded with ``asyncio.wait``, never
``asyncio.wait_for``: wait_for's own timeout cancel would reach the wedged
loop as the second cancel and end it, so an unbounded drain could not fail.
"""
from __future__ import annotations

import asyncio
import logging
from pathlib import Path

import pytest
from _git_fixtures import seed_repo
from _leaked_task_shapes import survives_one_cancel
from _merge_lane_fakes import FakeClock, LaneRun, make_lane

from orchestrator.config import GitConfig
from orchestrator.git_ops import GitOps
from orchestrator.merge_lane import MergeLane

pytestmark = pytest.mark.medium

# The lane's own name for its heartbeat task, which its shutdown log names.
_HEARTBEAT = 'merge-lane-heartbeat'

# How long a test lets the shutdown run before calling it wedged. It only makes
# a red run fail fast: a green one returns in about DETACHED_TASK_DRAIN_SECS.
_SHUTDOWN_RETURNS_WITHIN_SECS = 10.0


class _HeartbeatSleepSurvivesOneCancel(FakeClock):
    """A healthy verify clock whose sleep, in the lane's heartbeat task, absorbs the first cancel."""

    def __init__(self) -> None:
        super().__init__(content_mtime=1.0, content_tick=1.0)
        self.heartbeat_sleeping = asyncio.Event()
        self.heartbeat: asyncio.Task | None = None

    async def sleep(self, secs: float) -> None:
        task = asyncio.current_task()
        if task is None or task.get_name() != _HEARTBEAT:
            await super().sleep(secs)
            return
        self.heartbeat = task
        self.heartbeat_sleeping.set()
        await survives_one_cancel()


def _lane(tmp_path: Path, clock: FakeClock) -> MergeLane:
    git_config = GitConfig(
        main_branch='main', branch_prefix='task/', remote='origin',
        worktree_dir='.worktrees', push_after_advance=False,
    )
    lane = make_lane(GitOps(git_config, seed_repo(tmp_path / 'repo')), clock=clock)
    lane.DETACHED_TASK_DRAIN_SECS = 1.5
    return lane


async def _wait_bounded(task: asyncio.Task) -> bool:
    """Whether *task* ends within the bound; if not, cancel it again so a red run leaks nothing."""
    done, _ = await asyncio.wait({task}, timeout=_SHUTDOWN_RETURNS_WITHIN_SECS)
    if task not in done:
        task.cancel()
        await asyncio.wait({task})
    return task in done


def _warnings_naming(caplog: pytest.LogCaptureFixture, name: str) -> list[str]:
    return [
        record.getMessage() for record in caplog.records
        if record.levelno == logging.WARNING
        and record.name == 'orchestrator.merge_lane'
        and name in record.getMessage()
    ]


@pytest.mark.asyncio
class TestTheLaneLoopsEndWithinABoundOnShutdown:
    @pytest.mark.timing(reason="run()'s exit must return within its bounded heartbeat and reprobe drain")
    async def test_cancelling_run_without_stop_ends_a_heartbeat_that_survives_one_cancel(
        self, tmp_path: Path, caplog: pytest.LogCaptureFixture,
    ) -> None:
        clock = _HeartbeatSleepSurvivesOneCancel()
        lane = _lane(tmp_path, clock)
        run = LaneRun(asyncio.create_task(lane.run()))
        try:
            await run.reaches(clock.heartbeat_sleeping, label='heartbeat sleeping')
            with caplog.at_level(logging.WARNING, logger='orchestrator.merge_lane'):
                run.task.cancel()
                returned = await _wait_bounded(run.task)
        finally:
            await lane.stop()

        assert returned, f'run() did not return within {_SHUTDOWN_RETURNS_WITHIN_SECS}s of its cancel'
        assert clock.heartbeat is not None
        await asyncio.wait({clock.heartbeat})
        assert clock.heartbeat.cancelled()
        assert _warnings_naming(caplog, _HEARTBEAT), [record.getMessage() for record in caplog.records]

    @pytest.mark.timing(reason='stop() must return within its bounded heartbeat and reprobe drain')
    async def test_stop_then_cancelling_run_logs_a_heartbeat_that_survives_one_cancel_once(
        self, tmp_path: Path, caplog: pytest.LogCaptureFixture,
    ) -> None:
        """The harness's order: stop(), then cancel run().

        run()'s exit, released by stop(), and stop() itself both reach the
        heartbeat. Two drains each sending one cancel would end the task
        between them with neither seeing it survive one, so the wedge would
        go unlogged.
        """
        clock = _HeartbeatSleepSurvivesOneCancel()
        lane = _lane(tmp_path, clock)
        run = LaneRun(asyncio.create_task(lane.run()))
        try:
            await run.reaches(clock.heartbeat_sleeping, label='heartbeat sleeping')
            with caplog.at_level(logging.WARNING, logger='orchestrator.merge_lane'):
                stopped = await _wait_bounded(asyncio.create_task(lane.stop()))
        finally:
            run.task.cancel()
            await asyncio.wait({run.task})

        assert stopped, f'stop() did not return within {_SHUTDOWN_RETURNS_WITHIN_SECS}s'
        assert clock.heartbeat is not None
        await asyncio.wait({clock.heartbeat})
        assert clock.heartbeat.cancelled()
        assert len(_warnings_naming(caplog, _HEARTBEAT)) == 1, [record.getMessage() for record in caplog.records]
