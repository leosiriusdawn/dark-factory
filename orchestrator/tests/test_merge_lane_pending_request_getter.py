"""The merger's persistent request getter loses no request (task 8786).

The merger waits for a request on one persistent ``queue.get()`` task, kept
across its waits because cancelling a pending get can lose an item. Such a
getter can take a request while the merger is elsewhere, and then it is DONE,
holding a request nothing has buffered yet. These tests hold the merger in that
window and pin that the request is not lost there: the merger's acquire pass
buffers it (the harvest of task 7720), and ``stop()`` after a raw cancel of
``run()``, which leaves the done getter in place, resolves it with the
shutdown outcome.

Scene: an idle lane over a real tmp repo, on ``HeldMainReadGitOps``.
suffix_graph.py::SuffixConflictTracker.recompute reads main on every acquire
pass, and ``halt_admission()`` wakes an idle merger into that pass, so holding
the next main read holds the merger in its post-resume awaits. In an idle,
halted lane nothing else reads main. A request put on the queue then is taken
by the persistent getter and by nothing else.

Read through public seams only: ``run()``, ``halt_admission()``, ``stop()``,
the request queue, ``unfrozen_suffix()``, the ``snapshot()`` census and the
request's Future.
"""

from __future__ import annotations

import asyncio
import dataclasses
from pathlib import Path
from typing import Any

import pytest
from _git_fixtures import seed_repo
from _merge_lane_fakes import (
    HeldMainReadGitOps,
    LaneRun,
    branch_merge_request,
    lane_scene_config,
    lane_state,
    make_lane,
    running_lane,
)
from _orch_helpers import wait_responsive
from _poll_responsive import poll_responsive

from orchestrator.config import GitConfig
from orchestrator.merge_lane import MERGE_WORKER_SHUTDOWN_REASON, MergeLane, MergeRequest

pytestmark = [pytest.mark.asyncio, pytest.mark.medium]

_GIT = GitConfig(
    main_branch='main', branch_prefix='task/', worktree_dir='.worktrees',
    push_after_advance=False,
)


@dataclasses.dataclass(frozen=True)
class _Scene:
    """An idle lane, not yet running, and the request R the tests submit to it.

    *setup_reads* is how many times building R read main, before the lane ran.
    """

    lane: MergeLane
    queue: asyncio.Queue[Any]
    git_ops: HeldMainReadGitOps
    req: MergeRequest
    setup_reads: int


@pytest.fixture
def repo(tmp_path: Path) -> Path:
    return seed_repo(tmp_path / 'repo')


async def _scene(repo: Path) -> _Scene:
    config = lane_scene_config(repo, _GIT)
    git_ops = HeldMainReadGitOps(_GIT, repo, release=asyncio.Event(), entered=asyncio.Event())
    req = await branch_merge_request(git_ops, config, 'held', filename='held.txt')
    queue: asyncio.Queue[Any] = asyncio.Queue()
    return _Scene(
        lane=make_lane(git_ops, queue), queue=queue, git_ops=git_ops, req=req,
        setup_reads=git_ops.main_reads,
    )


async def _getter_holds_the_request(scene: _Scene, run: LaneRun) -> None:
    """With *scene*'s lane running as *run*, hold the merger in its
    post-resume main read and return once the persistent getter holds R.

    The merger's first acquire pass reads main once and then, with nothing
    to pick, parks on the getter with no further suspension; a finished
    first read therefore means the merger is parked. The hold is armed only
    then, so it catches the read of the pass ``halt_admission()`` wakes.
    """
    lane, req = scene.lane, scene.req
    await run.until(
        lambda: scene.git_ops.main_reads > scene.setup_reads,
        label="the merger's first acquire pass read main",
    )
    scene.git_ops.hold_next_main_read()
    lane.halt_admission('test: hold the merger in its post-resume recompute')
    await run.reaches(scene.git_ops.entered, label='merger held in its post-resume main read')
    await scene.queue.put(req)
    await run.until(scene.queue.empty, label='the persistent getter took R')
    assert req.request_id not in lane.unfrozen_suffix(), (
        f'R must be held by the getter alone, not yet buffered: {lane.snapshot()["entries"]!r}'
    )


class TestPendingRequestGetter:
    """A request the merger's persistent getter took while the merger was
    held in its post-resume awaits is not lost: the merger buffers it, or
    stop() resolves it."""

    async def test_a_request_taken_during_the_post_resume_awaits_is_buffered(
        self, repo: Path,
    ) -> None:
        scene = await _scene(repo)
        lane, req = scene.lane, scene.req
        async with running_lane(lane) as run:
            try:
                await _getter_holds_the_request(scene, run)
            finally:
                scene.git_ops.release.set()
            await poll_responsive(
                lambda: req.request_id in lane.unfrozen_suffix(),
                label="R buffered by the merger's acquire pass after the hold",
            )
            assert lane_state(lane, req.request_id) == 'queued', lane.snapshot()['entries']
            assert not req.result.done(), (
                f'admission is halted, so R must wait in its lane buffer: {req.result!r}'
            )

    @pytest.mark.defect('followup:12348:e3628c9b99e811c8')
    async def test_stop_resolves_a_request_held_by_the_mergers_done_getter(
        self, repo: Path,
    ) -> None:
        scene = await _scene(repo)
        lane, req = scene.lane, scene.req
        run = asyncio.create_task(lane.run())
        try:
            await _getter_holds_the_request(scene, LaneRun(run))
            run.cancel()
            await wait_responsive(
                asyncio.gather(run, return_exceptions=True),
                label='the raw-cancelled run() to return',
            )
        finally:
            # The stop under test. run() has returned and taken the merger
            # with it, so releasing the hold first wakes nothing that could
            # buffer R; on a give-up it frees the still-held merger.
            scene.git_ops.release.set()
            await lane.stop()
            if not run.done():
                run.cancel()
                await asyncio.gather(run, return_exceptions=True)

        assert req.result.done(), (
            "stop() stranded R: the merger's done persistent getter held it, "
            'and its merge() Future was never resolved'
        )
        assert req.result.result().reason == MERGE_WORKER_SHUTDOWN_REASON, req.result.result()
        assert lane_state(lane, req.request_id) is None, lane.snapshot()['entries']
