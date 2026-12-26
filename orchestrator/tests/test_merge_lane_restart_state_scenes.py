"""Restart tests for the merge-lane state the register marks restored or rebuilt and no other test restarts.

The register is ``orchestrator/src/orchestrator/merge_lane/restart_state.py``.
Each test here restarts through public constructors over the same journal,
the lane's own scenes through ``RestartScene``, and observes the state again.
"""
from __future__ import annotations

import asyncio
import dataclasses
from pathlib import Path
from typing import Any

import pytest
from _git_fixtures import README_SEED, seed_repo
from _merge_intake_fixtures import INTAKE_GIT
from _merge_lane_fakes import (
    LaneRun,
    RestartScene,
    branch_merge_request,
    killed,
    lane_entry,
    lane_scene_config,
    lane_state,
    running_lane,
)

from orchestrator.git_ops import GitOps
from orchestrator.merge_lane import MergeLane
from orchestrator.merge_lane.halt import OPERATOR_TOOL_HOLDER
from orchestrator.merge_lane.intake import enqueue_merge_request
from orchestrator.merge_lane.queue_store import (
    JournaledMergeQueue,
    MergeQueueStore,
    recover_pending_merges,
)
from orchestrator.merge_lane.tip_relation import select_recovery_winner
from orchestrator.merge_lane.types import MergeRequest
from orchestrator.narrow_gate_config import (
    NarrowCommandSet,
    NarrowGlobalCommands,
    NarrowMergeGateConfig,
)

pytestmark = [pytest.mark.asyncio, pytest.mark.medium]

DOCS_LANE = NarrowMergeGateConfig(
    enabled=True, docs_paths=['*.md'],
    global_commands=NarrowGlobalCommands(docs=NarrowCommandSet(test_command='true')),
)


def _scene(tmp_path: Path) -> RestartScene:
    git_ops = GitOps(INTAKE_GIT, seed_repo(tmp_path / 'repo', README_SEED))
    return RestartScene(
        git_ops=git_ops,
        config=lane_scene_config(
            git_ops.project_root, INTAKE_GIT, narrow_merge_gate=DOCS_LANE, merge_verify_min_free_disk_bytes=0,
        ),
        events_db=tmp_path / 'events.db',
        journal=tmp_path / 'merge_queue.json',
    )


async def _recovered_after_a_restart(scene: RestartScene, request: MergeRequest) -> MergeRequest:
    await enqueue_merge_request(JournaledMergeQueue(MergeQueueStore(scene.journal)), request, None)
    report = await recover_pending_merges(
        MergeQueueStore(scene.journal), asyncio.Queue(), scene.git_ops, scene.config,
        main_branch='main', branch_prefix='task/',
        enqueue_merge_request=enqueue_merge_request,
        select_recovery_winner=select_recovery_winner,
    )
    [recovered] = report['requests']
    return recovered


async def test_a_recovered_request_is_assigned_its_lane_again(tmp_path: Path) -> None:
    scene = _scene(tmp_path)
    first = await branch_merge_request(scene.git_ops, scene.config, '301', filename='notes.md')

    recovered = await _recovered_after_a_restart(scene, first)

    assert first.lane_assignment is not None
    assert recovered.request_id == first.request_id
    assert recovered.lane_assignment == first.lane_assignment
    assert recovered.lane == first.lane == 'docs'


JOURNALED_FIELDS = (
    'task_id', 'request_id', 'branch', 'worktree', 'task_files', 'snapshot_tip', 'generation', 'lane', 'enqueued_at',
)


async def test_a_recovered_request_carries_every_journaled_field(tmp_path: Path) -> None:
    scene = _scene(tmp_path)
    built = await branch_merge_request(scene.git_ops, scene.config, '302', filename='notes.md')
    first = dataclasses.replace(
        built, task_files=['notes.md'], generation=3, snapshot_tip=await scene.git_ops.get_main_sha(),
        enqueued_at=1_000.0,
    )

    recovered = await _recovered_after_a_restart(scene, first)

    assert {name: getattr(recovered, name) for name in JOURNALED_FIELDS} == {
        name: getattr(first, name) for name in JOURNALED_FIELDS
    }


def _waits_in_its_buffer(lane: MergeLane, queue: asyncio.Queue[Any], request: MergeRequest) -> bool:
    return queue.empty() and lane_state(lane, request.request_id) == 'queued'


async def test_a_request_buffered_in_its_lane_is_back_in_that_lane_after_a_restart(tmp_path: Path) -> None:
    scene = _scene(tmp_path)
    request = await branch_merge_request(scene.git_ops, scene.config, '303', filename='notes.md')
    queue = JournaledMergeQueue(MergeQueueStore(scene.journal))
    first = scene.lane(queue, run_id='first')
    first.operator_halt('hold the buffers', holder=OPERATOR_TOOL_HOLDER)
    run = asyncio.create_task(first.run())
    try:
        await enqueue_merge_request(queue, request, None)
        await LaneRun(run).until(
            lambda: _waits_in_its_buffer(first, queue, request),
            label='the request waits in its lane behind the halt', unresolved=[request],
        )
        before = lane_entry(first, request.request_id)
    finally:
        await killed(first, run)

    second, restarted, [recovered] = await scene.restarted(run_id='second')
    async with running_lane(second) as running:
        await running.until(
            lambda: _waits_in_its_buffer(second, restarted, recovered),
            label='the recovered request waits in its lane again', unresolved=[recovered],
        )
        after = lane_entry(second, request.request_id)

    assert before is not None and after is not None
    assert (after['lane'], after['state'], after['enqueued_at']) == (before['lane'], before['state'], before['enqueued_at'])
    assert after['lane'] == 'docs'
