"""The merge pool at the lane: what it records (task 9908) and the order it
takes requests in (task 9935).

Every recorded key is additive: ``merge_queued`` names the request, its lane, tier, pin,
head and age; ``merge_dequeued`` names the pick and everything still waiting at
that instant; ``merge_verify`` names the requests the verify covered and,
when its chain build stopped short, where and why (task 7259). Each
scene drives a real lane over a real tmp repo and reads the rows a real
``EventStore`` wrote. Recording must never change what the lane does, so the
scenes without a lookup, or with a raising one, must land exactly as the
scene with one does. The lane's readers (``unfrozen_suffix``,
``chain_snapshot`` and ``snapshot()``, which ``get_merge_queue``,
``merge_status`` and the heartbeat's head of line read) all list the waiting
requests in the pool order ``merge_pool.order`` names.
"""
from __future__ import annotations

import asyncio
import json
import sqlite3
import time
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import pytest
from _git_fixtures import seed_repo
from _live_merge_worker import REAL_GIT_MERGE_RESULT_TIMEOUT
from _merge_lane_fakes import (
    FakeVerifier,
    VerifyScript,
    hangs_until,
    lane_scene_config,
    passes,
    pinned_batch_size,
    running_lane,
)
from _merge_pool_fixtures import PriorityTable
from _merge_worker_drive import HEAVY_BARRIER_TEST_TIMEOUT
from _orch_helpers import wait_responsive
from _poll_responsive import poll_responsive
from shared.branch_names import QueuedBranch
from shared.scheduler_overrides import OverrideStore
from shared.scheduler_state import SchedulerStateSnapshot

from orchestrator.config import (
    GitConfig,
    MergeDeepConfig,
    OrchestratorConfig,
    apply_reload,
)
from orchestrator.eligibility_clock import EligibilityClock, EligibilityClockStore
from orchestrator.event_store import EventStore
from orchestrator.git_ops import GitOps, _run
from orchestrator.merge_lane import (
    MergeLane,
    MergeOutcome,
    MergeRequest,
    enqueue_merge_request,
)
from orchestrator.merge_pool_config import MergePoolConfig
from orchestrator.scheduler import Scheduler
from orchestrator.task_priority import TaskPriority, TaskPriorityLookup

pytestmark = [pytest.mark.asyncio, pytest.mark.timeout(HEAVY_BARRIER_TEST_TIMEOUT), pytest.mark.medium]

_GIT = GitConfig(
    main_branch='main', branch_prefix='task/', remote='origin',
    worktree_dir='.worktrees', push_after_advance=False,
)
_FIRST_SUBMITTED = 1000.0
_SHARED = ''.join(f'line{i}\n' for i in range(1, 21))

_RANK = {'pinned': 0, 'critical': 1, 'high': 2, 'medium': 3, 'low': 4}
_NEW_QUEUED_KEYS = ('request_id', 'lane', 'tier', 'pinned', 'head_sha', 'first_enqueued_at')
_NEW_DEQUEUED_KEYS = (
    'request_id', 'lane', 'tier', 'pinned', 'waiting', 'waiting_dropped',
    'halted_lanes', 'textual_conflict_pairs', 'footprint_pair_count',
)


class _Scene:
    def __init__(self, root: Path, *, chain_cap: int = 0) -> None:
        self.repo = seed_repo(root / 'repo')
        self.git_ops = GitOps(_GIT, self.repo)
        self.config = lane_scene_config(
            self.repo, _GIT, merge_deep=MergeDeepConfig(chain_cap=chain_cap),
            merge_train_coalesce_enabled=False, verify_host_policy='prefer_local',
        )
        self.db_path = root / 'events.db'
        self.store = EventStore(self.db_path, 'run-9908')
        self.queue: asyncio.Queue[MergeRequest] = asyncio.Queue()

    async def commit_shared(self) -> None:
        (self.repo / 'shared.txt').write_text(_SHARED)
        await _run(['git', 'add', 'shared.txt'], cwd=self.repo)
        await _run(['git', 'commit', '-m', 'seed shared.txt'], cwd=self.repo)

    def lane(
        self, verifier: FakeVerifier, task_priority: TaskPriorityLookup | None,
        *, merge_pool: MergePoolConfig | None = None,
    ) -> MergeLane:
        return MergeLane(
            self.git_ops, self.queue, event_store=self.store, verifier=verifier,
            task_priority=task_priority, merge_pool=merge_pool,
            merge_evidence=pinned_batch_size(max(self.config.merge_deep.chain_cap, 1)),
        )

    async def request(
        self, task_id: str, *, filename: str | None = None, content: str | None = None,
        snapshot_tip: bool = False,
    ) -> MergeRequest:
        worktree = (await self.git_ops.create_worktree(task_id)).path
        (worktree / (filename or f'{task_id}.py')).write_text(content or f'v_{task_id} = 1\n')
        await self.git_ops.commit(worktree, f'{task_id}: own work')
        head = await _head_of(worktree)
        return self._queued(task_id, worktree, snapshot_tip=head if snapshot_tip else None)

    async def request_at_tip_of(self, task_id: str, other: MergeRequest) -> MergeRequest:
        """A request whose branch sits at *other*'s branch tip, adding no commit of its own."""
        worktree = (await self.git_ops.create_worktree(task_id)).path
        await _run(['git', 'reset', '--hard', await _head_of(other.worktree)], cwd=worktree)
        return self._queued(task_id, worktree, snapshot_tip=None)

    def _queued(self, task_id: str, worktree: Path, *, snapshot_tip: str | None) -> MergeRequest:
        return MergeRequest(
            task_id=task_id,
            branch=QueuedBranch.parse(f'task/{task_id}', _GIT.branch_prefix),
            worktree=worktree,
            pre_rebased=False,
            task_files=None,
            module_configs=[],
            config=self.config,
            result=asyncio.get_running_loop().create_future(),
            merge_first_enqueued_at=_FIRST_SUBMITTED,
            snapshot_tip=snapshot_tip,
        )

    async def submit(self, req: MergeRequest, task_priority: TaskPriorityLookup | None) -> None:
        await enqueue_merge_request(self.queue, req, self.store, task_priority=task_priority)

    def rows(self, event_type: str) -> list[tuple[str, dict[str, Any]]]:
        conn = sqlite3.connect(str(self.db_path))
        try:
            found = conn.execute(
                'SELECT task_id, data FROM events WHERE event_type = ? ORDER BY id', (event_type,),
            ).fetchall()
        finally:
            conn.close()
        return [(task_id, json.loads(data)) for task_id, data in found]

    def data_of(self, event_type: str, task_id: str) -> list[dict[str, Any]]:
        return [data for tid, data in self.rows(event_type) if tid == task_id]


async def _head_of(worktree: Path) -> str:
    _, head, _ = await _run(['git', 'rev-parse', 'HEAD'], cwd=worktree)
    return head.strip()


def _raising(task_id: str) -> TaskPriority:
    raise RuntimeError(f'scheduler gone for {task_id}')


async def _outcomes(requests: list[MergeRequest]) -> dict[str, MergeOutcome]:
    return {
        req.task_id: await wait_responsive(
            req.result, timeout=REAL_GIT_MERGE_RESULT_TIMEOUT, label=f'{req.task_id} outcome',
        )
        for req in requests
    }


async def _two_sequential_merges(
    root: Path, task_priority: TaskPriorityLookup | None,
) -> tuple[_Scene, dict[str, MergeOutcome]]:
    scene = _Scene(root)
    reqs = [await scene.request('pa'), await scene.request('pb')]
    async with running_lane(scene.lane(FakeVerifier(), task_priority)):
        for req in reqs:
            await scene.submit(req, task_priority)
        outcomes = await _outcomes(reqs)
    return scene, outcomes


class TestSingleRequest:

    async def test_every_new_key_is_recorded_for_one_request(self, tmp_path: Path) -> None:
        scene = _Scene(tmp_path)
        req = await scene.request('solo', snapshot_tip=True)
        priority = PriorityTable({'solo': TaskPriority(tier='high', pinned=True)})

        async with running_lane(scene.lane(FakeVerifier(), priority)):
            await scene.submit(req, priority)
            outcome = (await _outcomes([req]))['solo']

        assert outcome.status == 'done', outcome
        (queued,) = scene.data_of('merge_queued', 'solo')
        assert {k: queued[k] for k in _NEW_QUEUED_KEYS} == {
            'request_id': req.request_id, 'lane': 'normal', 'tier': 'high', 'pinned': True,
            'head_sha': req.snapshot_tip, 'first_enqueued_at': _FIRST_SUBMITTED,
        }
        assert queued['branch'] == 'solo'
        (dequeued,) = scene.data_of('merge_dequeued', 'solo')
        assert {k: dequeued[k] for k in _NEW_DEQUEUED_KEYS} == {
            'request_id': req.request_id, 'lane': 'normal', 'tier': 'high', 'pinned': True,
            'waiting': [], 'waiting_dropped': 0, 'halted_lanes': [],
            'textual_conflict_pairs': [], 'footprint_pair_count': 0,
        }
        assert dequeued['branch'] == 'solo' and 'queue_depth' in dequeued
        verifies = scene.data_of('merge_verify', 'solo')
        assert verifies, 'the request was verified'
        for row in verifies:
            assert row['chain_items'] == 1
            assert row['chain_request_ids'] == [req.request_id]
            assert row['chain_task_ids'] == ['solo']

    async def test_an_unchanged_resubmission_carries_the_same_head_and_first_submission(
        self, tmp_path: Path,
    ) -> None:
        scene = _Scene(tmp_path)
        first = await scene.request('again', snapshot_tip=True)
        resubmitted = MergeRequest(
            task_id=first.task_id, branch=first.branch, worktree=first.worktree,
            pre_rebased=False, task_files=None, module_configs=[], config=scene.config,
            result=asyncio.get_running_loop().create_future(),
            merge_first_enqueued_at=first.merge_first_enqueued_at,
            snapshot_tip=first.snapshot_tip,
        )

        await scene.submit(first, None)
        await scene.submit(resubmitted, None)

        rows = scene.data_of('merge_queued', 'again')
        assert [row['request_id'] for row in rows] == [first.request_id, resubmitted.request_id]
        assert rows[0]['head_sha'] == rows[1]['head_sha'] == first.snapshot_tip
        assert rows[0]['first_enqueued_at'] == rows[1]['first_enqueued_at'] == _FIRST_SUBMITTED

    async def test_first_enqueued_at_falls_back_to_this_submission(self, tmp_path: Path) -> None:
        scene = _Scene(tmp_path)
        req = await scene.request('fresh')
        req.merge_first_enqueued_at = None

        await scene.submit(req, None)

        (row,) = scene.data_of('merge_queued', 'fresh')
        assert row['first_enqueued_at'] == req.enqueued_at
        assert row['head_sha'] is None

    async def test_base_tier_and_age_are_recorded_from_the_first_submission(
        self, tmp_path: Path,
    ) -> None:
        scene = _Scene(tmp_path)
        req = await scene.request('aged')
        req.merge_first_enqueued_at = time.time() - 3600
        priority = PriorityTable({
            'aged': TaskPriority(tier='pinned', pinned=True, base_tier='low', pin_order=1),
        })

        await scene.submit(req, priority)

        (row,) = scene.data_of('merge_queued', 'aged')
        assert (row['tier'], row['base_tier'], row['age_from']) == ('pinned', 'low', 'enqueue')
        assert 3600 <= row['age_secs'] < 3660

    async def test_a_millisecond_epoch_still_queues_and_records(self, tmp_path: Path) -> None:
        scene = _Scene(tmp_path)
        req = await scene.request('ms')
        req.merge_first_enqueued_at = time.time() * 1000

        await scene.submit(req, None)

        (row,) = scene.data_of('merge_queued', 'ms')
        assert (row['age_from'], row['age_secs']) == ('enqueue', 0.0)

    async def test_a_request_queued_before_the_first_tick_records_a_pinned_task_as_pinned(
        self, tmp_path: Path,
    ) -> None:
        scene = _Scene(tmp_path)
        req = await scene.request('early')
        overrides = OverrideStore(tmp_path / 'overrides.db')
        overrides.set_override(str(scene.config.project_root), 'early', pinned=True)
        snapshot_path = tmp_path / 'scheduler_state.json'
        snapshot = SchedulerStateSnapshot(effective_priorities={'early': 'low'})
        snapshot_path.write_text(json.dumps(snapshot.to_json()))
        scheduler = Scheduler(
            scene.config, override_store=overrides, state_snapshot_path=snapshot_path,
        )

        await scene.submit(req, scheduler.task_priority)

        (row,) = scene.data_of('merge_queued', 'early')
        assert (row['tier'], row['pinned'], row['base_tier'], row['age_from']) == (
            'pinned', True, 'low', 'enqueue',
        )

    async def test_a_request_for_a_ranked_task_records_its_age_from_the_first_eligible_stamp(
        self, tmp_path: Path,
    ) -> None:
        scene = _Scene(tmp_path)
        req = await scene.request('ranked')
        req.merge_first_enqueued_at = time.time() - 60
        store = EligibilityClockStore(tmp_path / 'scheduler_eligibility.db')
        EligibilityClock(store, str(scene.config.project_root)).observe(
            {'ranked'}, now=datetime.now(UTC) - timedelta(hours=2),
        )
        scheduler = Scheduler(scene.config, eligibility_clock_store=store)

        await scene.submit(req, scheduler.task_priority)

        (row,) = scene.data_of('merge_queued', 'ranked')
        assert row['age_from'] == 'anchor'
        assert row['age_secs'] >= 7200


class TestLookupFailureLeavesTheLaneAlone:

    @pytest.mark.parametrize('broken', [None, _raising], ids=['missing', 'raising'])
    async def test_keys_are_null_and_the_lane_lands_as_it_does_with_a_lookup(
        self, tmp_path: Path, broken: TaskPriorityLookup | None,
    ) -> None:
        good = PriorityTable({'pa': TaskPriority('high', False), 'pb': TaskPriority('low', True)})
        with_lookup, landed = await _two_sequential_merges(tmp_path / 'with', good)
        without, landed_without = await _two_sequential_merges(tmp_path / 'without', broken)

        assert {t: o.status for t, o in landed_without.items()} == {
            t: o.status for t, o in landed.items()
        } == {'pa': 'done', 'pb': 'done'}
        for kind in ('merge_queued', 'merge_dequeued', 'merge_verify', 'merge_finalized'):
            assert [t for t, _ in without.rows(kind)] == [t for t, _ in with_lookup.rows(kind)], kind
        for _, row in without.rows('merge_queued') + without.rows('merge_dequeued'):
            assert row['tier'] is None and row['pinned'] is None
        assert [row['tier'] for _, row in with_lookup.rows('merge_dequeued')] == ['high', 'low']
        assert [row['pinned'] for _, row in with_lookup.rows('merge_queued')] == [False, True]


class TestWaitingSetAtThePick:

    async def test_the_pick_lists_what_waits_in_scan_order_and_its_true_conflicts(
        self, tmp_path: Path,
    ) -> None:
        scene = _Scene(tmp_path)
        await scene.commit_shared()
        head = await scene.request('wx')
        left = await scene.request(
            'wb', filename='shared.txt', content=_SHARED.replace('line5\n', 'from-wb\n'),
        )
        right = await scene.request(
            'wc', filename='shared.txt', content=_SHARED.replace('line5\n', 'from-wc\n'),
        )
        loner = await scene.request('wd')
        loner.lane = 'high'
        priority = PriorityTable({'wb': TaskPriority('medium', False), 'wd': TaskPriority('high', True)})
        release, entered = asyncio.Event(), asyncio.Event()
        verifier = FakeVerifier(scripts={'wd': VerifyScript(
            result=passes().result, release=release, entered=entered,
        )})
        for req in (head, left, right, loner):
            await scene.submit(req, priority)

        pick_not_before = time.time()
        async with running_lane(scene.lane(verifier, priority)):
            try:
                await wait_responsive(entered.wait(), label='wd verify entry')
            finally:
                release.set()
        pick_not_after = time.time()

        first_task, first = scene.rows('merge_dequeued')[0]
        assert first_task == 'wd', 'the high lane picks first'
        assert [(w['task_id'], w['lane']) for w in first['waiting']] == [
            ('wx', 'normal'), ('wb', 'normal'), ('wc', 'normal'),
        ]
        by_task = {w['task_id']: w for w in first['waiting']}
        waited = by_task['wb'].pop('age_secs')
        assert by_task['wb'] == {
            'request_id': left.request_id, 'task_id': 'wb', 'lane': 'normal',
            'tier': 'medium', 'pinned': False, 'first_enqueued_at': _FIRST_SUBMITTED,
            'reserved': False, 'in_scan': False, 'in_graph': True, 'rank': _RANK['medium'],
        }
        rounding = 0.001
        assert pick_not_before - _FIRST_SUBMITTED - rounding <= waited <= pick_not_after - _FIRST_SUBMITTED + rounding
        assert by_task['wx']['tier'] is None
        assert first['in_graph'] and all(w['in_graph'] for w in first['waiting'])
        assert (first['tier'], first['pinned'], first['lane']) == ('high', True, 'high')
        assert first['textual_conflict_pairs'] == [sorted([left.request_id, right.request_id])]
        assert first['footprint_pair_count'] == 1
        assert first['waiting_dropped'] == 0


async def _held_head_burst(
    scene: _Scene, head: MergeRequest, followers: list[MergeRequest],
) -> dict[str, MergeOutcome]:
    """*head*, whose verify is held, then *followers* arriving in one burst; every outcome."""
    follower_ids = {req.task_id for req in followers}
    release, entered = asyncio.Event(), asyncio.Event()
    verifier = FakeVerifier(sequence=[hangs_until(release, entered=entered)])
    async with running_lane(scene.lane(verifier, None)):
        try:
            await scene.submit(head, None)
            await wait_responsive(entered.wait(), label='head verify entry')
            for req in followers:
                await scene.submit(req, None)
            await poll_responsive(
                lambda: any(t in follower_ids for t, _ in scene.rows('merge_dequeued')),
                timeout=REAL_GIT_MERGE_RESULT_TIMEOUT, label='a follower to be dequeued',
            )
        finally:
            release.set()
        return await _outcomes([head, *followers])


def _verify_rows(scene: _Scene) -> list[dict[str, Any]]:
    rows = [row for _, row in scene.rows('merge_verify')]
    for row in rows:
        assert len(row['chain_request_ids']) == len(row['chain_task_ids']) == row['chain_items']
    return rows


def _statuses(outcomes: dict[str, MergeOutcome]) -> dict[str, str]:
    return {t: o.status for t, o in outcomes.items()}


class TestBatchMembersOnMergeVerify:

    async def _burst(self, root: Path, *, chain_cap: int) -> tuple[_Scene, list[MergeRequest], dict[str, MergeOutcome]]:
        """A head whose verify is held, then three followers arriving in one burst."""
        scene = _Scene(root, chain_cap=chain_cap)
        head = await scene.request('bh')
        followers = [await scene.request(t) for t in ('b1', 'b2', 'b3')]
        return scene, followers, await _held_head_burst(scene, head, followers)

    async def test_a_chain_of_three_lists_its_members_as_built(self, tmp_path: Path) -> None:
        scene, followers, outcomes = await self._burst(tmp_path, chain_cap=6)

        assert _statuses(outcomes) == dict.fromkeys(('bh', 'b1', 'b2', 'b3'), 'done')
        (deep,) = [row for row in _verify_rows(scene) if row['chain_items'] > 1]
        assert deep['chain_items'] == 3
        assert deep['chain_request_ids'] == [req.request_id for req in followers]
        assert deep['chain_task_ids'] == ['b1', 'b2', 'b3']
        assert deep['chain_truncated_reason'] is None
        assert deep['chain_truncated_at'] is None

    async def test_chain_cap_zero_verifies_one_request_at_a_time(self, tmp_path: Path) -> None:
        scene, _, outcomes = await self._burst(tmp_path, chain_cap=0)

        assert _statuses(outcomes) == dict.fromkeys(('bh', 'b1', 'b2', 'b3'), 'done')
        rows = _verify_rows(scene)
        assert {tid for tid, _ in scene.rows('merge_verify')} == {'bh', 'b1', 'b2', 'b3'}
        for (task_id, _), row in zip(scene.rows('merge_verify'), rows, strict=True):
            assert row['chain_items'] == 1
            assert row['chain_task_ids'] == [task_id]
            assert row['chain_truncated_reason'] is None
            assert row['chain_truncated_at'] is None


class TestChainTruncationOnMergeVerify:
    """A burst behind a held head whose last follower stops the chain build:
    the chain-arm row says why, and names that follower."""

    @staticmethod
    def _assert_truncated_at_b3(scene: _Scene, reason: str) -> None:
        rows = _verify_rows(scene)
        (deep,) = [row for row in rows if row['chain_items'] > 1]
        assert deep['chain_task_ids'] == ['b1', 'b2']
        assert deep['chain_truncated_reason'] == reason
        assert deep['chain_truncated_at'] == 'b3'
        for row in rows:
            if row is not deep:
                assert row['chain_truncated_reason'] is None, row
                assert row['chain_truncated_at'] is None, row

    async def test_a_conflicting_last_follower_truncates_as_conflict(self, tmp_path: Path) -> None:
        scene = _Scene(tmp_path, chain_cap=6)
        await scene.commit_shared()
        head = await scene.request('bh')
        followers = [
            await scene.request('b1'),
            await scene.request(
                'b2', filename='shared.txt', content=_SHARED.replace('line5\n', 'from-b2\n'),
            ),
            await scene.request(
                'b3', filename='shared.txt', content=_SHARED.replace('line5\n', 'from-b3\n'),
            ),
        ]

        outcomes = await _held_head_burst(scene, head, followers)

        statuses = _statuses(outcomes)
        assert statuses.pop('b3') != 'done', 'b3 conflicts with landed b2'
        assert statuses == dict.fromkeys(('bh', 'b1', 'b2'), 'done')
        self._assert_truncated_at_b3(scene, 'conflict')

    async def test_a_last_follower_already_in_the_chain_truncates_as_already_merged(
        self, tmp_path: Path,
    ) -> None:
        scene = _Scene(tmp_path, chain_cap=6)
        head = await scene.request('bh')
        b1, b2 = await scene.request('b1'), await scene.request('b2')
        followers = [b1, b2, await scene.request_at_tip_of('b3', b2)]

        outcomes = await _held_head_burst(scene, head, followers)

        statuses = _statuses(outcomes)
        assert 'b3' in statuses
        assert {t: statuses[t] for t in ('bh', 'b1', 'b2')} == dict.fromkeys(('bh', 'b1', 'b2'), 'done')
        self._assert_truncated_at_b3(scene, 'already_merged')


class TestTheLaneReadsThePoolOrder:
    """Three low-tier requests, submitted youngest first, then a high-tier one,
    all buffered while admission is halted so the merger picks none of them."""

    _LOWS = (('pl-young', 3000.0), ('pl-mid', 2000.0), ('pl-old', 1000.0))
    _PRIORITY = ['pl-high', 'pl-old', 'pl-mid', 'pl-young']
    _ARRIVAL = ['pl-young', 'pl-mid', 'pl-old', 'pl-high']

    async def _buffered_readers(
        self, scene: _Scene, settings: MergePoolConfig, *, flip: OrchestratorConfig | None = None,
    ) -> tuple[list[str], list[str], list[tuple[str, str, int]], str | None]:
        table = {tid: TaskPriority(tier='low') for tid, _ in self._LOWS}
        table['pl-high'] = TaskPriority(tier='high')
        priority = PriorityTable(table)
        reqs = []
        for tid, first in (*self._LOWS, ('pl-high', 4000.0)):
            req = await scene.request(tid)
            req.merge_first_enqueued_at = first
            reqs.append(req)
        lane = scene.lane(FakeVerifier(), priority, merge_pool=settings)
        lane.halt_admission('task 9935: hold the pool still')
        async with running_lane(lane):
            for req in reqs:
                await scene.submit(req, priority)
            await poll_responsive(
                lambda: len(lane.unfrozen_suffix()) == len(reqs),
                timeout=REAL_GIT_MERGE_RESULT_TIMEOUT, label='all four buffered',
            )
            if flip is not None:
                apply_reload(scene.config, flip)
            by_rid = {req.request_id: req.task_id for req in reqs}
            suffix = [by_rid[rid] for rid in lane.unfrozen_suffix()]
            chain = [req.task_id for req in lane.chain_snapshot()]
            snap = lane.snapshot()
        entries = [(e['task_id'], e['state'], e['position']) for e in snap['entries']]
        return suffix, chain, entries, snap['head_of_line']

    @staticmethod
    def _queued(order: list[str]) -> list[tuple[str, str, int]]:
        return [(tid, 'queued', i) for i, tid in enumerate(order)]

    async def test_under_priority_every_reader_lists_the_high_tier_first(self, tmp_path: Path) -> None:
        suffix, chain, entries, head = await self._buffered_readers(
            _Scene(tmp_path), MergePoolConfig(order='priority'),
        )

        assert suffix == chain == self._PRIORITY
        assert entries == self._queued(self._PRIORITY)
        assert head == 'pl-high'

    async def test_under_arrival_every_reader_keeps_submission_order(self, tmp_path: Path) -> None:
        suffix, chain, entries, head = await self._buffered_readers(
            _Scene(tmp_path), MergePoolConfig(order='arrival'),
        )

        assert suffix == chain == self._ARRIVAL
        assert entries == self._queued(self._ARRIVAL)
        assert head == 'pl-young'

    async def test_a_reload_of_the_held_config_reorders_the_readers(self, tmp_path: Path) -> None:
        scene = _Scene(tmp_path)
        fresh = scene.config.model_copy(deep=True)
        fresh.merge_pool.order = 'priority'

        suffix, chain, entries, head = await self._buffered_readers(
            scene, scene.config.merge_pool, flip=fresh,
        )

        assert scene.config.merge_pool.order == 'priority'
        assert suffix == chain == self._PRIORITY
        assert entries == self._queued(self._PRIORITY)
        assert head == 'pl-high'


class TestThePickTakesThePoolOrderAndRecordsTheStanding:
    """Under ``merge_pool.order: priority`` the merger takes the best-standing
    request, and each ``merge_dequeued`` row says where the pick and every
    waiting request stood: ``rank`` and ``age_secs``."""

    _PRIORITY = MergePoolConfig(order='priority')

    @staticmethod
    async def _buffered(lane: MergeLane, count: int) -> None:
        await poll_responsive(
            lambda: len(lane.unfrozen_suffix()) == count,
            timeout=REAL_GIT_MERGE_RESULT_TIMEOUT, label=f'{count} buffered',
        )

    async def _lows(self, scene: _Scene, *task_ids: str) -> list[MergeRequest]:
        reqs = []
        for n, tid in enumerate(task_ids):
            req = await scene.request(tid)
            req.merge_first_enqueued_at = _FIRST_SUBMITTED + n
            reqs.append(req)
        return reqs

    async def test_row_1_the_high_tier_is_picked_ahead_of_older_low_tiers(
        self, tmp_path: Path,
    ) -> None:
        scene = _Scene(tmp_path)
        lows = await self._lows(scene, 'r1-a', 'r1-b', 'r1-c')
        high = await scene.request('r1-high')
        high.merge_first_enqueued_at = _FIRST_SUBMITTED + 100
        table = {req.task_id: TaskPriority(tier='low') for req in lows}
        table['r1-high'] = TaskPriority(tier='high')
        priority = PriorityTable(table)
        lane = scene.lane(FakeVerifier(), priority, merge_pool=self._PRIORITY)
        lane.halt_admission('task 9935: hold the pool until all four wait')

        async with running_lane(lane):
            for req in (*lows, high):
                await scene.submit(req, priority)
            await self._buffered(lane, 4)
            lane.resume_admission()
            outcomes = await _outcomes([*lows, high])

        assert {o.status for o in outcomes.values()} == {'done'}
        first_task, first = scene.rows('merge_dequeued')[0]
        assert first_task == 'r1-high'
        assert [w['task_id'] for w in first['waiting']] == ['r1-a', 'r1-b', 'r1-c']
        assert first['rank'] == _RANK['high']
        assert [w['rank'] for w in first['waiting']] == [_RANK['low']] * 3
        picked = (first['rank'], -first['age_secs'])
        for waiting in first['waiting']:
            assert 'base_rank' not in waiting
            assert picked <= (waiting['rank'], -waiting['age_secs']), waiting

    async def test_row_2_a_pin_arriving_mid_verify_waits_for_the_verify_it_does_not_cancel(
        self, tmp_path: Path,
    ) -> None:
        scene = _Scene(tmp_path)
        low = await scene.request('r2-low')
        pinned = await scene.request('r2-pin')
        priority = PriorityTable({
            'r2-low': TaskPriority(tier='low'),
            'r2-pin': TaskPriority(tier='pinned', pinned=True, base_tier='low', pin_order=1),
        })
        release, entered = asyncio.Event(), asyncio.Event()
        verifier = FakeVerifier(scripts={'r2-low': VerifyScript(
            result=passes().result, release=release, entered=entered,
        )})

        async with running_lane(scene.lane(verifier, priority, merge_pool=self._PRIORITY)):
            try:
                await scene.submit(low, priority)
                await wait_responsive(entered.wait(), label='r2-low verify entry')
                await scene.submit(pinned, priority)
                await poll_responsive(
                    lambda: any(t == 'r2-pin' for t, _ in scene.rows('merge_queued')),
                    timeout=REAL_GIT_MERGE_RESULT_TIMEOUT, label='the pin queued',
                )
            finally:
                release.set()
            outcomes = await _outcomes([low, pinned])

        assert {t: o.status for t, o in outcomes.items()} == {'r2-low': 'done', 'r2-pin': 'done'}
        assert verifier.verified.count('r2-low') == 1, 'the held verify was never re-run'
        assert [t for t, _ in scene.rows('merge_dequeued')] == ['r2-low', 'r2-pin']

    async def test_row_21_a_pin_is_honoured_before_the_schedulers_first_tick(
        self, tmp_path: Path,
    ) -> None:
        scene = _Scene(tmp_path)
        lows = await self._lows(scene, 'r21-a', 'r21-b', 'r21-c')
        pinned = await scene.request('r21-pin')
        pinned.merge_first_enqueued_at = _FIRST_SUBMITTED + 100
        overrides = OverrideStore(tmp_path / 'overrides.db')
        overrides.set_override(str(scene.config.project_root), 'r21-pin', pinned=True)
        snapshot_path = tmp_path / 'scheduler_state.json'
        snapshot = SchedulerStateSnapshot(effective_priorities=dict.fromkeys(
            ('r21-a', 'r21-b', 'r21-c', 'r21-pin'), 'low',
        ))
        snapshot_path.write_text(json.dumps(snapshot.to_json()))
        scheduler = Scheduler(
            scene.config, override_store=overrides, state_snapshot_path=snapshot_path,
        )
        lane = scene.lane(FakeVerifier(), scheduler.task_priority, merge_pool=self._PRIORITY)
        lane.halt_admission('task 9935: hold the pool until all four wait')
        for req in (*lows, pinned):
            await scene.submit(req, scheduler.task_priority)

        async with running_lane(lane):
            await self._buffered(lane, 4)
            lane.resume_admission()
            outcomes = await _outcomes([*lows, pinned])

        assert {o.status for o in outcomes.values()} == {'done'}
        first_task, first = scene.rows('merge_dequeued')[0]
        assert first_task == 'r21-pin'
        assert (first['tier'], first['rank']) == ('pinned', _RANK['pinned'])
