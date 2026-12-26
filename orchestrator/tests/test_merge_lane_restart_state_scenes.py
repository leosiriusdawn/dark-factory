"""Restart tests for the merge-lane state the register marks restored or rebuilt and no other test restarts.

The register is ``orchestrator/src/orchestrator/merge_lane/restart_state.py``.
Each test here restarts through a component's public constructor over the same
store and observes the state again.
"""
from __future__ import annotations

import asyncio
from pathlib import Path

import pytest
from _git_fixtures import README_SEED, seed_repo
from _merge_intake_fixtures import INTAKE_GIT
from _merge_lane_fakes import branch_merge_request, lane_scene_config

from orchestrator.git_ops import GitOps
from orchestrator.merge_lane.intake import enqueue_merge_request
from orchestrator.merge_lane.queue_store import (
    JournaledMergeQueue,
    MergeQueueStore,
    recover_pending_merges,
)
from orchestrator.merge_lane.tip_relation import select_recovery_winner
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


async def test_a_recovered_request_is_assigned_its_lane_again(tmp_path: Path) -> None:
    git_ops = GitOps(INTAKE_GIT, seed_repo(tmp_path / 'repo', README_SEED))
    config = lane_scene_config(git_ops.project_root, INTAKE_GIT, narrow_merge_gate=DOCS_LANE)
    journal = tmp_path / 'merge_queue.json'
    first = await branch_merge_request(git_ops, config, '301', filename='notes.md')
    await enqueue_merge_request(JournaledMergeQueue(MergeQueueStore(journal)), first, None)
    assert first.lane_assignment is not None

    restarted: asyncio.Queue = asyncio.Queue()
    report = await recover_pending_merges(
        MergeQueueStore(journal), restarted, git_ops, config,
        main_branch='main', branch_prefix='task/',
        enqueue_merge_request=enqueue_merge_request,
        select_recovery_winner=select_recovery_winner,
    )

    [recovered] = report['requests']
    assert recovered.request_id == first.request_id
    assert recovered.lane_assignment == first.lane_assignment
    assert recovered.lane == first.lane == 'docs'
