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
from _batch_state_scene import (
    HoldingTreeVerifier,
    batch_rows,
    chain_items,
    deep_scene,
    nth_call,
    red_with,
    task_request,
)
from _git_fixtures import README_SEED, seed_repo
from _merge_intake_fixtures import INTAKE_GIT
from _merge_lane_fakes import (
    FakeVerifier,
    LaneRun,
    ProcessEnd,
    RecordingEscalations,
    RestartScene,
    branch_merge_request,
    hangs_until,
    killed,
    lane_scene_config,
    running_lane,
    stopped,
)

from orchestrator.event_store import EventStore, EventType
from orchestrator.git_ops import GitOps
from orchestrator.merge_lane import MergeLane, MergeRequest
from orchestrator.merge_lane.batch_state import ESCALATION_TASK_ID

pytestmark = [pytest.mark.asyncio, pytest.mark.medium]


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
    return [e for e in escalations.filed if e.level == 1 and e.task_id == ESCALATION_TASK_ID]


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
            assert (entry['cleared_at'], entry['alone'], entry['in_scan']) == (None, False, False)


_MEMBERS = ('S', 'F1', 'F2', 'F3')


def _first_alone_verify(files: frozenset[str]) -> bool:
    return files == {'F1.txt'}


class TestAloneSurvivesARestart:
    """The un-chained mark's restart row (task 11047), now over the journal: alone is restored at start."""

    @pytest.mark.parametrize('end', [pytest.param(killed, id='killed'), pytest.param(stopped, id='stopped')])
    async def test_a_red_batch_s_members_verify_alone_after_a_restart(
        self, tmp_path: Path, end: ProcessEnd,
    ) -> None:
        """F3 is red, so S, F1, F2 and F3 are alone; the process ends, killed
        or gracefully stopped, while F1 verifies alone. The restarted lane
        recovers the four from the journal, shows them alone, and verifies
        each alone although G1-G3 wait behind them, chainable."""
        scene = deep_scene(tmp_path)
        first: dict[str, MergeRequest] = {name: await task_request(scene, name) for name in _MEMBERS}
        await _first_process_ends_while_verifying_alone(scene, first, end)
        assert chain_items(scene, 'S') == [4]
        verified_before = {name: len(chain_items(scene, name)) for name in _MEMBERS}

        verifier = HoldingTreeVerifier(red_with('F3'), hold=lambda files: True)
        lane, queue, recovered = await scene.restarted(
            run_id='second', verifier=verifier, speculation_depth=1, remote_runners=[],
        )
        assert sorted(r.request_id for r in recovered) == sorted(r.request_id for r in first.values())
        later = {name: await task_request(scene, name) for name in ('G1', 'G2', 'G3')}
        async with running_lane(lane) as run:
            for request in later.values():
                queue.put_nowait(request)
            await run.reaches(verifier.entered, label='the first verify after the restart')
            alone = {entry['task_id']: entry['alone'] for entry in lane.snapshot()['entries']}
            verifier.release.set()
            statuses = {r.task_id: (await run.outcome(r)).status for r in [*recovered, *later.values()]}

        assert {name: alone.get(name) for name in _MEMBERS} == dict.fromkeys(_MEMBERS, True)
        assert statuses == {'S': 'done', 'F1': 'done', 'F2': 'done', 'F3': 'blocked', 'G1': 'done', 'G2': 'done', 'G3': 'done'}
        for name in _MEMBERS:
            assert chain_items(scene, name)[verified_before[name]:] == [1], name
        assert [row['ok'] for row in _rebuilds(scene)] == [True, True]


async def _first_process_ends_while_verifying_alone(
    scene: RestartScene, requests: dict[str, MergeRequest], end: ProcessEnd,
) -> None:
    """Run a first lane until F1 verifies alone after the red batch, then *end* it."""
    verifier = HoldingTreeVerifier(red_with('F3'), hold=_first_alone_verify)
    queue: asyncio.Queue[Any] = asyncio.Queue()
    lane = scene.lane(queue, run_id='first', verifier=verifier, speculation_depth=1, remote_runners=[])
    run = asyncio.create_task(lane.run())
    for request in requests.values():
        queue.put_nowait(request)
    try:
        await LaneRun(run).reaches(verifier.entered, label='F1 verifying alone after the red batch')
    finally:
        await end(lane, run)


class TestClearedSurvivesARestart:
    """Row 40, the cleared part: cleared links come back cleared, and land as cleared."""

    async def test_cleared_links_are_cleared_after_a_kill(self, tmp_path: Path) -> None:
        """Every tree is green; the advance for B2 fails its CAS, so B2 and B3
        are cleared. The process is killed while B2's batch over B3 verifies.
        The restarted lane shows both cleared, and both land as cleared."""
        scene = deep_scene(tmp_path, advance_fails_at=3)
        first = {name: await task_request(scene, name) for name in ('S', 'B1', 'B2', 'B3')}
        verifier = HoldingTreeVerifier(red_with(), hold=nth_call(2, lambda files: len(files) == 4))
        queue: asyncio.Queue[Any] = asyncio.Queue()
        lane = scene.lane(queue, run_id='first', verifier=verifier, speculation_depth=1, remote_runners=[])
        run = asyncio.create_task(lane.run())
        for request in first.values():
            queue.put_nowait(request)
        try:
            await LaneRun(run).reaches(verifier.entered, label="B2's batch verify under way")
        finally:
            await killed(lane, run)

        again = HoldingTreeVerifier(red_with(), hold=lambda files: True)
        restarted, _, recovered = await scene.restarted(
            run_id='second', verifier=again, speculation_depth=1, remote_runners=[],
        )
        assert sorted(r.task_id for r in recovered) == ['B2', 'B3']
        async with running_lane(restarted) as second:
            await second.reaches(again.entered, label='the first verify after the restart')
            cleared = {entry['task_id']: entry['cleared_at'] is not None for entry in restarted.snapshot()['entries']}
            again.release.set()
            statuses = {r.task_id: (await second.outcome(r)).status for r in recovered}

        assert (cleared.get('B2'), cleared.get('B3')) == (True, True)
        assert statuses == {'B2': 'done', 'B3': 'done'}
        landed = {row['request_id']: row['kind'] for row in batch_rows(scene, 'landed')}
        assert {r.task_id: landed[r.request_id] for r in recovered} == {'B2': 'cleared', 'B3': 'cleared'}
        assert [row['ok'] for row in _rebuilds(scene)] == [True, True]
