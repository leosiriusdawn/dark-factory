"""The merge lane's batch state across a restart (task 11051, plans/merge-pool-batches-prd.md 6.6).

Every start rebuilds the batch state from the events db before the first
pick and writes a ``merge_batch_state_rebuild`` row; a rebuild that fails
starts empty, files one L1, and the next start rebuilds from the fresh
checkpoint it wrote. Successive processes are RestartScene lanes over one
events db and one merge journal.
"""
from __future__ import annotations

import asyncio
from pathlib import Path
from typing import Any

import pytest
from _git_fixtures import README_SEED, seed_repo
from _merge_intake_fixtures import INTAKE_GIT
from _merge_lane_fakes import (
    FakeVerifier,
    RecordingEscalations,
    RestartScene,
    branch_merge_request,
    hangs_until,
    lane_scene_config,
    running_lane,
)

from orchestrator.event_store import EventStore, EventType
from orchestrator.git_ops import GitOps
from orchestrator.merge_lane import MergeLane

pytestmark = [pytest.mark.asyncio, pytest.mark.medium]

_SENTINEL = '__merge_batch_state__'


def _scene(tmp_path: Path) -> RestartScene:
    repo = seed_repo(tmp_path / 'repo', README_SEED)
    return RestartScene(
        git_ops=GitOps(INTAKE_GIT, repo),
        config=lane_scene_config(repo, INTAKE_GIT, merge_verify_min_free_disk_bytes=0),
        events_db=tmp_path / 'events.db',
        journal=tmp_path / 'merge_queue.json',
    )


def _rebuilds(scene: RestartScene) -> list[dict[str, Any]]:
    rows = scene.events('reader').fetch_events_after([EventType.merge_batch_state_rebuild], 0, 1000)
    return [row['data'] for row in rows]


def _batch_state_l1s(escalations: RecordingEscalations) -> list[Any]:
    return [e for e in escalations.filed if e.level == 1 and e.task_id == _SENTINEL]


def _rebuilt(lane: MergeLane) -> bool:
    return lane.snapshot()['evidence']['rebuilt_ok'] is not None


class TestEveryStartRebuilds:

    async def test_a_start_writes_one_ok_rebuild_row(self, tmp_path: Path) -> None:
        scene = _scene(tmp_path)
        lane = scene.lane(asyncio.Queue(), run_id='first')

        async with running_lane(lane) as run:
            await run.until(lambda: _rebuilt(lane), label='the rebuild ran')
            assert lane.snapshot()['evidence']['rebuilt_ok'] is True

        assert [row['ok'] for row in _rebuilds(scene)] == [True]

    async def test_a_failed_rebuild_starts_empty_and_batching_continues(self, tmp_path: Path) -> None:
        scene = _scene(tmp_path)
        EventStore(scene.events_db, 'planter').emit(
            EventType.merge_batch_state_checkpoint, data={'alone': 'not a mapping'},
        )
        escalations = RecordingEscalations()
        queue: asyncio.Queue[Any] = asyncio.Queue()
        lane = scene.lane(queue, run_id='first', escalation_queue=escalations)
        request = await branch_merge_request(scene.git_ops, scene.config, '301', filename='a.txt')

        async with running_lane(lane) as run:
            await run.until(lambda: _rebuilt(lane), label='the rebuild ran')
            queue.put_nowait(request)
            outcome = await run.outcome(request)

        assert outcome.status == 'done'
        assert [(row['ok'], row['reason']) for row in _rebuilds(scene)] == [(False, 'checkpoint_undecodable')]
        assert len(_batch_state_l1s(escalations)) == 1

        restarted, _, _ = await scene.restarted(run_id='second')
        async with running_lane(restarted) as run:
            await run.until(lambda: _rebuilt(restarted), label='the second rebuild ran')

        assert [row['ok'] for row in _rebuilds(scene)] == [False, True]


class TestSnapshot:

    async def test_every_entry_says_cleared_alone_and_in_scan(self, tmp_path: Path) -> None:
        scene = _scene(tmp_path)
        release, entered = asyncio.Event(), asyncio.Event()
        queue: asyncio.Queue[Any] = asyncio.Queue()
        lane = scene.lane(queue, run_id='first', verifier=FakeVerifier(hangs_until(release, entered=entered)))
        request = await branch_merge_request(scene.git_ops, scene.config, '401', filename='b.txt')

        async with running_lane(lane) as run:
            queue.put_nowait(request)
            await run.reaches(entered, label='the verify started')
            entries = lane.snapshot()['entries']
            release.set()
            await run.outcome(request)

        assert entries
        for entry in entries:
            assert (entry['cleared'], entry['alone'], entry['in_scan']) == (False, False, False)
