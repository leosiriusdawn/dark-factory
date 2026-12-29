"""The merge pipeline's depth, through one worker accessor (task 5622).

``MergeLane.pipeline_depth()`` is the count ``snapshot()['depth']`` and
``merge_heartbeat.depth`` report: every live request in the pipeline, in-flight
stages included, minus requests whose outcome is already decided. Each scene
drives a real lane over a real tmp repo and reads only public seams:
``pipeline_depth()``, ``snapshot()`` and the rows a real ``EventStore`` wrote.
"""
from __future__ import annotations

import asyncio
import json
import sqlite3
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any

import pytest
from _git_fixtures import seed_repo
from _live_merge_worker import REAL_GIT_MERGE_RESULT_TIMEOUT
from _merge_lane_fakes import (
    FakeVerifier,
    hangs_until,
    lane_scene_config,
    pinned_batch_size,
    running_lane,
)
from _merge_worker_drive import HEAVY_BARRIER_TEST_TIMEOUT
from _orch_helpers import wait_responsive
from _poll_responsive import poll_responsive
from shared.branch_names import QueuedBranch

from orchestrator.config import GitConfig, MergeDeepConfig
from orchestrator.event_store import EventStore
from orchestrator.git_ops import GitOps
from orchestrator.merge_lane import (
    MergeLane,
    MergeOutcome,
    MergeRequest,
    enqueue_merge_request,
)
from orchestrator.narrow_gate_config import NarrowMergeGateConfig

pytestmark = [pytest.mark.asyncio, pytest.mark.timeout(HEAVY_BARRIER_TEST_TIMEOUT), pytest.mark.medium]

_GIT = GitConfig(
    main_branch='main', branch_prefix='task/', remote='origin',
    worktree_dir='.worktrees', push_after_advance=False,
)
_FOLLOWERS = ('b1', 'b2', 'b3')


class _Scene:
    def __init__(self, root: Path) -> None:
        self.repo = seed_repo(root / 'repo')
        self.git_ops = GitOps(_GIT, self.repo)
        self.config = lane_scene_config(
            self.repo, _GIT, merge_deep=MergeDeepConfig(chain_cap=0),
            merge_train_coalesce_enabled=False, verify_host_policy='prefer_local',
            # The gate stays off, whatever its default: with it off,
            # enqueue_merge_request never suspends (assign_queue_lane awaits no
            # docs classification), so back-to-back submits all land before
            # the merger can pick one. The busy-lane depths rely on that.
            narrow_merge_gate=NarrowMergeGateConfig(enabled=False),
        )
        self.db_path = root / 'events.db'
        self.store = EventStore(self.db_path, 'run-5622')
        self.queue: asyncio.Queue[MergeRequest] = asyncio.Queue()

    def lane(
        self, verifier: FakeVerifier | None = None, lane_type: type[MergeLane] = MergeLane,
    ) -> MergeLane:
        return lane_type(
            self.git_ops, self.queue, event_store=self.store,
            verifier=verifier if verifier is not None else FakeVerifier(),
            merge_evidence=pinned_batch_size(1),
        )

    async def request(self, task_id: str) -> MergeRequest:
        worktree = (await self.git_ops.create_worktree(task_id)).path
        (worktree / f'{task_id}.py').write_text(f'v_{task_id} = 1\n')
        await self.git_ops.commit(worktree, f'{task_id}: own work')
        return MergeRequest(
            task_id=task_id,
            branch=QueuedBranch.parse(f'task/{task_id}', _GIT.branch_prefix),
            worktree=worktree,
            pre_rebased=False,
            task_files=None,
            module_configs=[],
            config=self.config,
            result=asyncio.get_running_loop().create_future(),
        )

    async def submit(self, req: MergeRequest, lane: MergeLane | None = None) -> None:
        await enqueue_merge_request(
            self.queue, req, self.store,
            pipeline_depth=lane.pipeline_depth if lane is not None else None,
        )

    @asynccontextmanager
    async def held_head_burst(self, *, report_depth: bool) -> AsyncIterator[MergeLane]:
        """A running lane whose head is held in verify while three followers queue.

        Yields once a follower has been dequeued. On exit the head is released
        and all four requests must land. With *report_depth* the submits hand
        the lane's accessor to merge_queued.
        """
        head = await self.request('bh')
        followers = [await self.request(t) for t in _FOLLOWERS]
        release, entered = asyncio.Event(), asyncio.Event()
        lane = self.lane(FakeVerifier(sequence=[hangs_until(release, entered=entered)]))
        provider = lane if report_depth else None
        async with running_lane(lane):
            try:
                await self.submit(head, provider)
                await wait_responsive(entered.wait(), label='head verify entry')
                for req in followers:
                    await self.submit(req, provider)
                await poll_responsive(
                    lambda: any(t in _FOLLOWERS for t, _ in self.rows('merge_dequeued')),
                    timeout=REAL_GIT_MERGE_RESULT_TIMEOUT, label='a follower to be dequeued',
                )
                yield lane
            finally:
                release.set()
            outcomes = await _outcomes([head, *followers])
        assert {t: o.status for t, o in outcomes.items()} == dict.fromkeys(
            ('bh', *_FOLLOWERS), 'done',
        )

    def rows(self, event_type: str) -> list[tuple[str, dict[str, Any]]]:
        conn = sqlite3.connect(str(self.db_path))
        try:
            found = conn.execute(
                'SELECT task_id, data FROM events WHERE event_type = ? ORDER BY id', (event_type,),
            ).fetchall()
        finally:
            conn.close()
        return [(task_id, json.loads(data)) for task_id, data in found]


async def _outcomes(requests: list[MergeRequest]) -> dict[str, MergeOutcome]:
    return {
        req.task_id: await wait_responsive(
            req.result, timeout=REAL_GIT_MERGE_RESULT_TIMEOUT, label=f'{req.task_id} outcome',
        )
        for req in requests
    }


class TestPipelineDepthIsTheSnapshotDepth:

    async def test_an_idle_lane_counts_its_inbox(self, tmp_path: Path) -> None:
        scene = _Scene(tmp_path)
        lane = scene.lane()
        for task_id in ('i1', 'i2', 'i3'):
            await scene.submit(await scene.request(task_id))

        assert lane.pipeline_depth() == lane.snapshot()['depth'] == 3

    async def test_a_decided_request_is_not_counted(self, tmp_path: Path) -> None:
        scene = _Scene(tmp_path)
        lane = scene.lane()
        kept, decided = await scene.request('d1'), await scene.request('d2')
        await scene.submit(kept)
        await scene.submit(decided)

        decided.result.cancel()

        assert lane.pipeline_depth() == lane.snapshot()['depth'] == 1

    async def test_a_busy_lane_counts_every_stage_as_snapshot_does(self, tmp_path: Path) -> None:
        scene = _Scene(tmp_path)
        async with scene.held_head_burst(report_depth=False) as lane:
            # One synchronous block: no await between the two reads.
            depth, snapshot_depth = lane.pipeline_depth(), lane.snapshot()['depth']
        assert depth == snapshot_depth == 4


class TestTheEventsReportThePipelineDepth:

    async def test_the_events_report_the_pipeline_depth(self, tmp_path: Path) -> None:
        scene = _Scene(tmp_path)
        async with scene.held_head_burst(report_depth=True):
            pass

        queued = scene.rows('merge_queued')
        assert [(t, row['queue_depth']) for t, row in queued] == [
            ('bh', 1), ('b1', 2), ('b2', 3), ('b3', 4),
        ]
        dequeued = scene.rows('merge_dequeued')
        assert [row['queue_depth'] for t, row in dequeued if t == 'bh'] == [1]
        first_follower = next(row for t, row in dequeued if t in _FOLLOWERS)
        assert first_follower['queue_depth'] == 4, (
            'the head in verify, the picked follower and the two still waiting'
        )

    async def test_merge_dequeued_omits_a_depth_it_could_not_read(self, tmp_path: Path) -> None:
        scene = _Scene(tmp_path)
        lane = scene.lane(lane_type=_UnreadableDepthLane)
        req = await scene.request('u1')
        async with running_lane(lane):
            await scene.submit(req)
            outcomes = await _outcomes([req])
        assert outcomes['u1'].status == 'done'

        dequeued = [row for t, row in scene.rows('merge_dequeued') if t == 'u1']
        assert len(dequeued) == 1
        assert 'queue_depth' not in dequeued[0], (
            'an unknown depth is absent, as on merge_queued, never null'
        )


class _UnreadableDepthLane(MergeLane):
    """A lane whose depth accessor always fails, as a broken census would."""

    def pipeline_depth(self) -> int:
        raise RuntimeError('census unavailable')
