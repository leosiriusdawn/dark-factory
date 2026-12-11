"""The boundary rows of plans/priority-at-later-gates-prd.md §7, driven through public seams.

One real ``Scheduler`` answers ``task_priority`` for both later gates, as the
harness wires it: the merge lane (its pool order, its enqueue records, its
``note_pick``) and verify admission (``AdmissionPriorityWiring``). Tiers come
from the scheduler's own ticks or its flushed state file, pins from the
override store, age anchors from its first-eligible stamps; the lane and the
admission gate write every row read back here. Row 5 is void (PRD §6.4, note
of 2026-11-20): no fronted suspect list exists, and rows 1-4 cover the
suspect-free pool order.
"""
from __future__ import annotations

import asyncio
import copy
import json
import sqlite3
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import pytest
from _git_fixtures import seed_repo
from _live_merge_worker import REAL_GIT_MERGE_RESULT_TIMEOUT
from _merge_lane_fakes import FakeVerifier, VerifyScript, lane_scene_config, passes, running_lane
from _merge_worker_drive import HEAVY_BARRIER_TEST_TIMEOUT
from _orch_helpers import HermeticMcpSession, wait_responsive
from _poll_responsive import poll_responsive
from escalation.queue import EscalationQueue

from orchestrator.config import (
    DepthRow,
    GitConfig,
    MergeDeepConfig,
    OrchestratorConfig,
    PsiAdmissionConfig,
    StarvationWatchdogConfig,
)
from orchestrator.eligibility_clock import EligibilityClockStore
from orchestrator.event_store import EventStore
from orchestrator.git_ops import GitOps, _run
from orchestrator.merge_lane import (
    MergeLane,
    MergeOutcome,
    MergeRequest,
    QueuedBranch,
    enqueue_merge_request,
)
from orchestrator.merge_lane.types import MergeLaneName
from orchestrator.merge_pool_config import MergePoolConfig
from orchestrator.overrides import OverrideStore
from orchestrator.scheduler import Scheduler
from orchestrator.sentinel_l1 import file_sentinel_l1, resolve_sentinel_l1
from orchestrator.task_priority import TaskPriority, TaskPriorityLookup
from orchestrator.unknown_tier_streak import PriorityGate, UnknownTierStreak

pytestmark = [
    pytest.mark.asyncio,
    pytest.mark.medium,
    pytest.mark.timeout(HEAVY_BARRIER_TEST_TIMEOUT),
    pytest.mark.usefixtures('forbid_live_mcp'),
]

_GIT = GitConfig(
    main_branch='main', branch_prefix='task/', remote='origin',
    worktree_dir='.worktrees', push_after_advance=False,
)
_RANK = {'pinned': 0, 'critical': 1, 'high': 2, 'medium': 3, 'low': 4}
_PRIORITY = MergePoolConfig(order='priority')
_ARRIVAL = MergePoolConfig(order='arrival')
_HOUR = 3600.0
_NOW = datetime.now(UTC)


def _task(task_id: str, priority: str, *, deps: tuple[str, ...] = (), **metadata: Any) -> dict[str, Any]:
    return {
        'id': task_id, 'title': f'task {task_id}', 'status': 'pending', 'priority': priority,
        'dependencies': list(deps), 'metadata': {'files': [f'mod_{task_id}/work.py'], **metadata},
    }


class _TaskStore(HermeticMcpSession):
    """The scheduler's task store: a mutable task list behind the MCP port."""

    def __init__(self, tasks: list[dict[str, Any]]) -> None:
        super().__init__()
        self.tasks = tasks

    def find(self, task_id: str) -> dict[str, Any]:
        return next(t for t in self.tasks if str(t['id']) == task_id)

    def set_status(self, task_id: str, status: str) -> None:
        self.find(task_id)['status'] = status

    async def call_tool(self, name: str, arguments: dict, timeout: float = 30) -> dict:
        if name == 'get_tasks':
            wanted = arguments.get('statuses')
            return self._envelope(json.dumps({'tasks': [
                copy.deepcopy(t) for t in self.tasks if wanted is None or t['status'] in wanted
            ]}))
        if name == 'get_statuses':
            ids = arguments.get('ids')
            return self._envelope(json.dumps({'statuses': {
                str(t['id']): t['status'] for t in self.tasks if ids is None or str(t['id']) in ids
            }}))
        return await super().call_tool(name, arguments, timeout)


class _SchedulerRig:
    """A real Scheduler over a task store, injected clocks and on-disk stores in *root*."""

    def __init__(self, root: Path, project_root: Path, tasks: list[dict[str, Any]]) -> None:
        self.root = root
        self.project_root = project_root
        self.store = _TaskStore(tasks)
        self.wall = [_NOW]
        self.mono = [1_000_000.0]
        self.overrides = OverrideStore(root / 'scheduler_overrides.db')
        self.scheduler = self._build()
        self.constructed_mono = self.mono[0]
        self.scheduler.finish_startup()

    def _build(self) -> Scheduler:
        config = OrchestratorConfig(
            project_root=self.project_root,
            max_per_module=1,
            psi_admission=PsiAdmissionConfig(enabled=False),
            starvation_watchdog=StarvationWatchdogConfig(enabled=False),
        )
        config.fairness.skip_threshold = 9999
        return Scheduler(
            config,
            event_store=EventStore(self.root / 'runs.db', 'run-9940'),
            mcp_session=self.store,
            time_source=lambda: self.mono[0],
            wall_time_source=lambda: self.wall[0],
            override_store=self.overrides,
            eligibility_clock_store=EligibilityClockStore(self.root / 'scheduler_eligibility.db'),
            state_snapshot_path=self.root / 'scheduler_state.json',
        )

    @property
    def lookup(self) -> TaskPriorityLookup:
        return self.scheduler.task_priority

    def at(self, hours_ago: float) -> datetime:
        """Set both clocks to *hours_ago* before the module's now; returns the wall time."""
        self.wall[0] = _NOW - timedelta(hours=hours_ago)
        self.mono[0] = 1_000_000.0 - hours_ago * _HOUR
        return self.wall[0]

    async def tick(self) -> str | None:
        """One tick; a dispatched task is claimed ``in-progress`` as its workflow would."""
        assignment = await self.scheduler.acquire_next()
        if assignment is None:
            return None
        self.store.set_status(assignment.task_id, 'in-progress')
        return assignment.task_id

    def finish(self, task_id: str, status: str = 'done') -> None:
        self.scheduler.release(task_id)
        self.store.set_status(task_id, status)

    def pin(self, task_id: str) -> None:
        self.overrides.set_override(str(self.project_root), task_id, pinned=True)

    def restart(self) -> Scheduler:
        """A second Scheduler over the same stores and state file, as a restarted process builds it."""
        self.scheduler = self._build()
        return self.scheduler


class _LaneScene:
    """A real repo, GitOps and EventStore; the lane and its requests are built per row."""

    def __init__(self, root: Path) -> None:
        self.repo = seed_repo(root / 'repo')
        self.git_ops = GitOps(_GIT, self.repo)
        self.config = lane_scene_config(
            self.repo, _GIT,
            merge_deep=MergeDeepConfig(chain_cap=0, depth_table=[DepthRow(0.0, 2)]),
            merge_train_coalesce_enabled=False, verify_host_policy='prefer_local',
        )
        self.db_path = root / 'events.db'
        self.store = EventStore(self.db_path, 'run-9940-lane')
        self.queue: asyncio.Queue[MergeRequest] = asyncio.Queue()

    def lane(
        self, verifier: FakeVerifier, lookup: TaskPriorityLookup | None, *,
        merge_pool: MergePoolConfig, note_pick: Callable[[TaskPriority], None],
    ) -> MergeLane:
        return MergeLane(
            self.git_ops, self.queue, event_store=self.store, verifier=verifier,
            task_priority=lookup, merge_pool=merge_pool, note_pick=note_pick,
        )

    async def commit(self, filename: str, content: str) -> None:
        (self.repo / filename).write_text(content)
        await _run(['git', 'add', filename], cwd=self.repo)
        await _run(['git', 'commit', '-m', f'seed {filename}'], cwd=self.repo)

    async def request(
        self, task_id: str, *, filename: str | None = None, content: str | None = None,
        enqueued_at: float | None = None, first_enqueued_at: float | None = None,
        lane: MergeLaneName = 'normal',
    ) -> MergeRequest:
        worktree = (await self.git_ops.create_worktree(task_id)).path
        (worktree / (filename or f'{task_id}.py')).write_text(content or f'v_{task_id} = 1\n')
        await self.git_ops.commit(worktree, f'{task_id}: own work')
        stamps = {} if enqueued_at is None else {'enqueued_at': enqueued_at}
        return MergeRequest(
            task_id=task_id,
            branch=QueuedBranch.parse(f'task/{task_id}', _GIT.branch_prefix),
            worktree=worktree,
            pre_rebased=False,
            task_files=None,
            module_configs=[],
            config=self.config,
            result=asyncio.get_running_loop().create_future(),
            merge_first_enqueued_at=first_enqueued_at,
            lane=lane,
            **stamps,
        )

    async def submit(self, req: MergeRequest, lookup: TaskPriorityLookup | None) -> None:
        await enqueue_merge_request(self.queue, req, self.store, task_priority=lookup)

    def rows(self, event_type: str) -> list[tuple[str, dict[str, Any]]]:
        conn = sqlite3.connect(str(self.db_path))
        try:
            found = conn.execute(
                'SELECT task_id, data FROM events WHERE event_type = ? ORDER BY id', (event_type,),
            ).fetchall()
        finally:
            conn.close()
        return [(task_id, json.loads(data)) for task_id, data in found]

    def picks(self) -> list[str]:
        return [task_id for task_id, _ in self.rows('merge_dequeued')]

    def queued(self, task_id: str) -> dict[str, Any]:
        (row,) = [data for tid, data in self.rows('merge_queued') if tid == task_id]
        return row


def _streak(gate: PriorityGate, queue: EscalationQueue) -> UnknownTierStreak:
    """The unknown-tier streak as harness.py::Harness._unknown_tier_streak builds it."""
    return UnknownTierStreak(
        gate, lookup_wired=True,
        escalate=lambda l1: file_sentinel_l1(queue, l1),
        resolve=lambda sentinel, resolution: resolve_sentinel_l1(queue, sentinel, resolution),
    )


async def _buffered(lane: MergeLane, count: int) -> None:
    await poll_responsive(
        lambda: len(lane.unfrozen_suffix()) == count,
        timeout=REAL_GIT_MERGE_RESULT_TIMEOUT, label=f'{count} buffered',
    )


async def _landed(requests: list[MergeRequest]) -> dict[str, MergeOutcome]:
    outcomes = {
        req.task_id: await wait_responsive(
            req.result, timeout=REAL_GIT_MERGE_RESULT_TIMEOUT, label=f'{req.task_id} outcome',
        )
        for req in requests
    }
    assert {t: o.status for t, o in outcomes.items()} == dict.fromkeys(outcomes, 'done'), outcomes
    return outcomes


class _Boundary:
    """One row's world: the lane scene, a scheduler over it, and an escalation queue."""

    def __init__(self, root: Path, tasks: list[dict[str, Any]]) -> None:
        self.scene = _LaneScene(root)
        self.rig = _SchedulerRig(root, self.scene.repo, tasks)
        self.escalations = EscalationQueue(root / 'esc')
        self.merge_streak = _streak(PriorityGate.MERGE_POOL, self.escalations)

    def lane(self, merge_pool: MergePoolConfig, verifier: FakeVerifier | None = None) -> MergeLane:
        return self.scene.lane(
            verifier or FakeVerifier(), self.rig.lookup,
            merge_pool=merge_pool, note_pick=self.merge_streak.note_pick,
        )

    async def submit(self, *requests: MergeRequest) -> None:
        for req in requests:
            await self.scene.submit(req, self.rig.lookup)

    async def land_buffered(self, lane: MergeLane, requests: list[MergeRequest]) -> None:
        """Buffer *requests* under a halt, then resume and wait for all of them to land."""
        lane.halt_admission('task 9940: hold the pool until every request waits')
        async with running_lane(lane):
            await self.submit(*requests)
            await _buffered(lane, len(requests))
            lane.resume_admission()
            await _landed(requests)


class TestPriorityGatesBoundary:

    async def test_row_01_a_high_tier_is_picked_ahead_of_older_low_tiers(self, tmp_path: Path) -> None:
        world = _Boundary(tmp_path, [
            _task('L1', 'low'), _task('L2', 'low'), _task('L3', 'low'), _task('H', 'high'),
        ])
        await world.rig.tick()
        reqs = [await world.scene.request(tid) for tid in ('L1', 'L2', 'L3', 'H')]

        await world.land_buffered(world.lane(_PRIORITY), reqs)

        first_task, first = world.scene.rows('merge_dequeued')[0]
        assert first_task == 'H'
        assert first['rank'] == _RANK['high']
        assert sorted(w['task_id'] for w in first['waiting']) == ['L1', 'L2', 'L3']
        picked = (first['rank'], -first['age_secs'])
        for waiting in first['waiting']:
            assert waiting['rank'] == _RANK['low'], waiting
            assert picked <= (waiting['rank'], -waiting['age_secs']), waiting

    async def test_row_02_a_pin_arriving_mid_verify_waits_for_that_verify(self, tmp_path: Path) -> None:
        world = _Boundary(tmp_path, [_task('A', 'low'), _task('B', 'low'), _task('P', 'low')])
        await world.rig.tick()
        reqs = {tid: await world.scene.request(tid) for tid in ('A', 'B', 'P')}
        release, entered = asyncio.Event(), asyncio.Event()
        verifier = FakeVerifier(scripts={'A': VerifyScript(
            result=passes().result, release=release, entered=entered,
        )})
        lane = world.lane(_PRIORITY, verifier)

        async with running_lane(lane):
            try:
                await world.submit(reqs['A'])
                await wait_responsive(entered.wait(), label='A verify entry')
                lane.halt_admission('task 9940: B waits while A verifies')
                await world.submit(reqs['B'])
                world.rig.pin('P')
                await world.rig.tick()
                await world.submit(reqs['P'])
                await _buffered(lane, 2)
                lane.resume_admission()
            finally:
                release.set()
            await _landed(list(reqs.values()))

        assert verifier.verified.count('A') == 1, 'the held verify was neither cancelled nor re-run'
        assert world.scene.picks() == ['A', 'P', 'B']

    async def test_row_04_the_high_lane_goes_ahead_of_a_pin(self, tmp_path: Path) -> None:
        world = _Boundary(tmp_path, [_task('FIX', 'low'), _task('P', 'medium')])
        world.rig.pin('P')
        await world.rig.tick()
        fix = await world.scene.request('FIX', lane='high')
        pinned = await world.scene.request('P')

        await world.land_buffered(world.lane(_PRIORITY), [pinned, fix])

        assert world.scene.picks()[0] == 'FIX'
        assert world.scene.queued('P')['tier'] == 'pinned'
