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

R reaches the getter in one of two ways. Put straight on the queue, R is fresh:
the lane registers a request only when it buffers it, so no census lists it.
Requeued after its verify met a contended lease, R is already registered, as
queued, which is the incident's shape: the census went on listing R as queued
after ``stop()``. That scene holds R's verify until the merger is held, so
there too only the merger reads main. Neither scene can show whether
``stop()`` also retires R.
``snapshot()`` stops listing a request once its Future is decided
(worker.py::SpeculativeMergeWorker._decided_predispatch_ids), so resolving R
already takes it off the census.

Read through public seams only: ``run()``, ``halt_admission()``, ``stop()``,
the request queue, ``unfrozen_suffix()``, the ``snapshot()`` census and the
request's Future.
"""

from __future__ import annotations

import asyncio
import contextlib
import dataclasses
from collections.abc import AsyncIterator
from pathlib import Path
from typing import Any

import pytest
from _git_fixtures import seed_repo
from _merge_lane_fakes import (
    FakeVerifier,
    HeldMainReadGitOps,
    LaneRun,
    VerifyScript,
    branch_merge_request,
    lane_scene_config,
    lane_state,
    make_lane,
    raises_after,
    running_lane,
)
from _orch_helpers import wait_responsive
from _poll_responsive import poll_responsive

from orchestrator.config import GitConfig
from orchestrator.git_ops import MergeVerifyLeaseContended
from orchestrator.merge_lane import MERGE_WORKER_SHUTDOWN_REASON, MergeLane, MergeRequest

pytestmark = [pytest.mark.asyncio, pytest.mark.medium]

_GIT = GitConfig(
    main_branch='main', branch_prefix='task/', worktree_dir='.worktrees',
    push_after_advance=False,
)


class _WatchedQueue(asyncio.Queue[Any]):
    """The lane's request queue, counting the ``get()`` calls waiting on it.

    The merger's persistent getter is the only ``get()`` on this queue, so
    ``waiting_gets == 1`` means that getter is live and has taken nothing, and
    the merger that started it is parked on it. The getter's first step runs
    only once the merger has suspended in its wait.
    """

    def __init__(self) -> None:
        super().__init__()
        self.waiting_gets = 0

    async def get(self) -> Any:
        self.waiting_gets += 1
        try:
            return await super().get()
        finally:
            self.waiting_gets -= 1


@dataclasses.dataclass(frozen=True)
class _Scene:
    """An idle lane, not yet running, and the request R the tests submit to it.

    *setup_reads* is how many times building R read main, before the lane ran.
    """

    lane: MergeLane
    queue: _WatchedQueue
    git_ops: HeldMainReadGitOps
    req: MergeRequest
    setup_reads: int


@pytest.fixture
def repo(tmp_path: Path) -> Path:
    return seed_repo(tmp_path / 'repo')


async def _scene(repo: Path, *, verify: VerifyScript | None = None) -> _Scene:
    """The scene, R's verify following *verify* when given, else passing."""
    config = lane_scene_config(repo, _GIT)
    git_ops = HeldMainReadGitOps(_GIT, repo, release=asyncio.Event(), entered=asyncio.Event())
    req = await branch_merge_request(git_ops, config, 'held', filename='held.txt')
    queue = _WatchedQueue()
    verifier = FakeVerifier(scripts={} if verify is None else {req.task_id: verify})
    return _Scene(
        lane=make_lane(git_ops, queue, verifier=verifier), queue=queue, git_ops=git_ops,
        req=req, setup_reads=git_ops.main_reads,
    )


@contextlib.asynccontextmanager
async def _raw_cancelled_then_stopped(
    lane: MergeLane, *releases: asyncio.Event,
) -> AsyncIterator[LaneRun]:
    """Run *lane* for the block, then raw-cancel its ``run()``, then ``stop()`` it.

    The raw cancel ends ``run()`` and the merger with it, and leaves a done
    persistent getter in place (worker.py::SpeculativeMergeWorker._detach_pending_getter).
    The ``stop()`` after it is the stop under test. Every event in *releases*
    is set before it: ``run()`` has returned, so nothing they wake can buffer
    a request the getter holds, and on a give-up they free a still-held lane.
    """
    run = asyncio.create_task(lane.run())
    try:
        yield LaneRun(run)
        run.cancel()
        await wait_responsive(
            asyncio.gather(run, return_exceptions=True),
            label='the raw-cancelled run() to return',
        )
    finally:
        for release in releases:
            release.set()
        await lane.stop()
        if not run.done():
            run.cancel()
            await asyncio.gather(run, return_exceptions=True)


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


async def _getter_holds_the_requeued_request(
    scene: _Scene, run: LaneRun, verify_release: asyncio.Event, verify_entered: asyncio.Event,
) -> None:
    """With *scene*'s lane running as *run*, and R's verify set to raise a
    contended lease once *verify_release* is set, hold the merger in its
    post-resume main read and return once the persistent getter holds the
    requeued R.

    After dispatching R the merger parks on a fresh getter, which
    ``waiting_gets`` shows; ``main_reads`` cannot, as the merge and dispatch
    read main too. The verify's contended lease then requeues R onto the
    queue, registered queued, and that getter takes it.
    """
    lane, req = scene.lane, scene.req
    await scene.queue.put(req)
    await run.reaches(verify_entered, label="R's verify under way", unresolved=[req])
    await run.until(
        lambda: scene.queue.waiting_gets == 1,
        label='the merger parked on a fresh persistent getter', unresolved=[req],
    )
    scene.git_ops.hold_next_main_read()
    lane.halt_admission('test: hold the merger in its post-resume recompute')
    await run.reaches(
        scene.git_ops.entered, label='merger held in its post-resume main read', unresolved=[req],
    )
    verify_release.set()
    await run.until(
        lambda: scene.queue.waiting_gets == 0,
        label='the persistent getter took the requeued R', unresolved=[req],
    )
    entries = lane.snapshot()['entries']
    assert lane_state(lane, req.request_id) == 'queued', (
        f'the requeue must leave R registered as queued: {entries!r}'
    )
    assert scene.queue.empty(), f'R must be off the queue: {entries!r}'
    assert req.request_id not in lane.unfrozen_suffix(), (
        f'R must be held by the getter alone, not yet buffered: {entries!r}'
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
        """A fresh R is never registered, so no census lists it before or
        after stop(): its Future is the whole observation here."""
        scene = await _scene(repo)
        req = scene.req
        async with _raw_cancelled_then_stopped(scene.lane, scene.git_ops.release) as run:
            await _getter_holds_the_request(scene, run)

        assert req.result.done(), (
            "stop() stranded R: the merger's done persistent getter held it, "
            'and its merge() Future was never resolved'
        )
        assert req.result.result().reason == MERGE_WORKER_SHUTDOWN_REASON, req.result.result()

    @pytest.mark.defect('followup:12348:e3628c9b99e811c8')
    async def test_stop_ends_a_requeued_request_held_by_the_mergers_done_getter(
        self, repo: Path,
    ) -> None:
        """A requeued R is registered as queued when the getter takes it.
        After stop() its Future is resolved and the census no longer lists
        it. The census check fails only while R is undecided: it cannot tell
        a retired R from one that is resolved but still registered."""
        verify_release, verify_entered = asyncio.Event(), asyncio.Event()
        contended = MergeVerifyLeaseContended(Path('/x/_merge-verify.lock'), 300.0)
        scene = await _scene(
            repo, verify=raises_after(verify_release, contended, entered=verify_entered),
        )
        lane, req = scene.lane, scene.req
        async with _raw_cancelled_then_stopped(lane, scene.git_ops.release, verify_release) as run:
            await _getter_holds_the_requeued_request(scene, run, verify_release, verify_entered)

        assert req.result.done(), (
            "stop() stranded the requeued R: the merger's done persistent getter "
            'held it, and its merge() Future was never resolved'
        )
        assert req.result.result().reason == MERGE_WORKER_SHUTDOWN_REASON, req.result.result()
        assert lane_state(lane, req.request_id) is None, (
            f'the census still lists the requeued R after stop(): {lane.snapshot()["entries"]!r}'
        )
