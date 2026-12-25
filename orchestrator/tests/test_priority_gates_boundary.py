"""The boundary rows of plans/priority-at-later-gates-prd.md §7, driven through public seams.

One real ``Scheduler`` answers ``task_priority`` for both later gates, as the
harness wires it: the merge lane (its pool order, its enqueue records, its
``note_pick``) and verify admission (``AdmissionPriorityWiring``). Tiers come
from the scheduler's own ticks or its flushed state file, pins from the
override store, age anchors from its first-eligible stamps; the lane and the
admission gate write every row read back here. Row 5 is void (PRD §6.4, note
of 2026-11-20): no fronted suspect list exists, and rows 1-4 cover the
suspect-free pool order.

``TestPinTierBoundary`` carries rows 15-20 and 24: a pin reaches its unfinished
prerequisites at all three gates. Its lock contention comes only from holder
tasks the scheduler itself dispatched, and its hold history only from their
real dispatch-to-release spans.
"""
from __future__ import annotations

import asyncio
import copy
import dataclasses
import itertools
import json
import os
import shlex
import shutil
import time
from collections.abc import AsyncIterator, Callable
from contextlib import AsyncExitStack
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import pytest
import pytest_asyncio
from _git_fixtures import seed_repo
from _live_merge_worker import REAL_GIT_MERGE_RESULT_TIMEOUT
from _merge_lane_fakes import FakeVerifier, VerifyScript, lane_scene_config, passes, running_lane
from _merge_worker_drive import HEAVY_BARRIER_TEST_TIMEOUT, make_merge_request
from _orch_helpers import HermeticMcpSession, wait_responsive
from _poll_responsive import poll_responsive
from escalation.queue import EscalationQueue
from fused_memory.backends.sqlite_task_backend import SqliteTaskBackend
from fused_memory.config.schema import TaskmasterConfig
from fused_memory.middleware.project_prefix_registry import ProjectPrefixRegistry
from fused_memory.middleware.task_interceptor import TaskInterceptor
from fused_memory.middleware.ticket_store import TicketStore
from fused_memory.models.scope import resolve_project_id
from fused_memory.recon_state.event_buffer import EventBuffer
from shared.pin_vocab import OverrideSource
from shared.scheduler_overrides import OverrideStore, OverrideValidationError
from shared.scheduler_state import PinQueueEntry, SchedulerStateSnapshot

from orchestrator.config import (
    GitConfig,
    MergeDeepConfig,
    OrchestratorConfig,
    PsiAdmissionConfig,
    StarvationWatchdogConfig,
)
from orchestrator.eligibility_clock import EligibilityClockStore
from orchestrator.event_store import EventStore, EventType
from orchestrator.git_ops import GitOps
from orchestrator.merge_lane import (
    MergeLane,
    MergeOutcome,
    MergeRequest,
    enqueue_merge_request,
)
from orchestrator.merge_lane.types import MergeLaneName
from orchestrator.merge_pool_config import MergePoolConfig
from orchestrator.pause_policy import PauseClass
from orchestrator.scheduler import Scheduler
from orchestrator.scheduler_priority_lookup import PAUSED_PIN_REFRESH_SECS
from orchestrator.sentinel_l1 import file_sentinel_l1, resolve_sentinel_l1
from orchestrator.task_priority import TaskPriority, TaskPriorityLookup
from orchestrator.unknown_tier_streak import PriorityGate, UnknownTierStreak
from orchestrator.verify import admission_policy
from orchestrator.verify_admission_gate import (
    AdmissionGrant,
    AdmissionOrder,
    AdmissionPlan,
    AdmissionPolicy,
    AdmissionPriorityWiring,
    gate_for,
    report_pick,
)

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
_SHARED = ''.join(f'line{i}\n' for i in range(1, 21))


def _task(task_id: str, priority: str, *, deps: tuple[str, ...] = (), **metadata: Any) -> dict[str, Any]:
    return {
        'id': task_id, 'title': f'task {task_id}', 'status': 'pending', 'priority': priority,
        'dependencies': list(deps), 'metadata': {'files': [f'mod_{task_id}/work.py'], **metadata},
    }


def _keeper() -> dict[str, Any]:
    """Keeps the active fetch non-empty, so every tick runs its phases; never a candidate."""
    task = _task('K', 'low')
    task['status'] = 'deferred'
    return task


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


_MONO_AT_CONSTRUCTION = 1_000_000.0


class _SchedulerRig:
    """A real Scheduler over a task store, injected clocks and on-disk stores in *root*.

    The rig is built *starts_hours_ago* before its ``now``; both clocks then
    move forward together, never back, as a running process sees them.
    """

    def __init__(
        self, root: Path, project_root: Path, tasks: list[dict[str, Any]], *, starts_hours_ago: float,
        watchdog: StarvationWatchdogConfig | None = None,
    ) -> None:
        self.now = datetime.now(UTC)
        self.root = root
        self.project_root = project_root
        self.watchdog = watchdog or StarvationWatchdogConfig(enabled=False)
        self.store = _TaskStore(tasks)
        self._constructed_wall = self.now - timedelta(hours=starts_hours_ago)
        self.wall = [self._constructed_wall]
        self.mono = [_MONO_AT_CONSTRUCTION]
        self.overrides = OverrideStore(root / 'scheduler_overrides.db')
        self.event_store = EventStore(root / 'runs.db', 'run-9940')
        self.scheduler = self._build()
        self.scheduler.finish_startup()

    def _build(self) -> Scheduler:
        config = OrchestratorConfig(
            project_root=self.project_root,
            max_per_module=1,
            psi_admission=PsiAdmissionConfig(enabled=False),
            starvation_watchdog=self.watchdog,
        )
        return Scheduler(
            config,
            event_store=self.event_store,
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
        """Move both clocks forward to *hours_ago* before the rig's now; returns the wall time."""
        return self._move_to(self.now - timedelta(hours=hours_ago))

    def advance(self, secs: float) -> datetime:
        return self._move_to(self.wall[0] + timedelta(seconds=secs))

    def _move_to(self, wall: datetime) -> datetime:
        assert wall >= self.wall[0], f'the rig clocks only move forward: {wall} < {self.wall[0]}'
        self.wall[0] = wall
        self.mono[0] = _MONO_AT_CONSTRUCTION + (wall - self._constructed_wall).total_seconds()
        return wall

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

    async def hold(self, task_id: str, file: str, secs: float) -> None:
        """Dispatch a fresh task on *file*, hold it *secs*, then finish it: one real hold span."""
        self.store.tasks.append(_task(task_id, 'medium', files=[file]))
        assert await self.tick() == task_id
        self.advance(secs)
        self.finish(task_id)

    def pin(self, task_id: str, *, pin_order: int | None = None) -> None:
        self.overrides.set_override(str(self.project_root), task_id, pinned=True, pin_order=pin_order)

    def unpin(self, task_id: str) -> None:
        self.overrides.clear_override(str(self.project_root), task_id, 'pinned')

    def reserve_now(self, task_id: str) -> None:
        self.overrides.set_override(str(self.project_root), task_id, reserve_now=True)

    def pin_order_of(self, task_id: str) -> int | None:
        return self.overrides.get_overrides(str(self.project_root))[task_id].pin_order

    def snapshot(self) -> SchedulerStateSnapshot:
        return self.scheduler.get_state_snapshot()

    def events(self, event_type: EventType) -> list[tuple[str, dict[str, Any]]]:
        return [(event['task_id'], event['data']) for event in self.event_store.fetch_events_by_type(event_type)]

    async def restart(self) -> Scheduler:
        """Stop this Scheduler and build a second over the same stores and state file, as a restart does."""
        await self.scheduler.aclose()
        self.scheduler = self._build()
        return self.scheduler


class _LaneScene:
    """A real repo, GitOps and EventStore; the lane and its requests are built per row."""

    def __init__(self, root: Path) -> None:
        self.repo = seed_repo(root / 'repo')
        self.git_ops = GitOps(_GIT, self.repo)
        self.config = lane_scene_config(
            self.repo, _GIT,
            merge_deep=MergeDeepConfig(chain_cap=0),
            merge_train_coalesce_enabled=False, verify_host_policy='prefer_local',
        )
        self.store = EventStore(root / 'events.db', 'run-9940-lane')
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
        assert await self.git_ops.commit(self.repo, f'seed {filename}') is not None

    async def request(
        self, task_id: str, *, filename: str | None = None, content: str | None = None,
        enqueued_at: float | None = None, first_enqueued_at: float | None = None,
        lane: MergeLaneName = 'normal',
    ) -> MergeRequest:
        worktree = (await self.git_ops.create_worktree(task_id)).path
        (worktree / (filename or f'{task_id}.py')).write_text(content or f'v_{task_id} = 1\n')
        assert await self.git_ops.commit(worktree, f'{task_id}: own work') is not None
        return dataclasses.replace(
            make_merge_request(task_id, self._branch(task_id), worktree, self.config),
            lane=lane,
            enqueued_at=time.time() if enqueued_at is None else enqueued_at,
            merge_first_enqueued_at=first_enqueued_at,
        )

    async def submit(self, req: MergeRequest, lookup: TaskPriorityLookup | None) -> None:
        await enqueue_merge_request(self.queue, req, self.store, task_priority=lookup)

    def rows(self, event_type: EventType) -> list[tuple[str, dict[str, Any]]]:
        return [(event['task_id'], event['data']) for event in self.store.fetch_events_by_type(event_type)]

    async def head_of(self, task_id: str) -> str:
        sha = await self.git_ops.resolve_branch_sha(self._branch(task_id))
        assert sha is not None, task_id
        return sha

    def picks(self) -> list[str]:
        return [task_id for task_id, _ in self.rows(EventType.merge_dequeued)]

    def queued(self, task_id: str) -> dict[str, Any]:
        (row,) = [data for tid, data in self.rows(EventType.merge_queued) if tid == task_id]
        return row

    @staticmethod
    def _branch(task_id: str) -> str:
        return f'{_GIT.branch_prefix}{task_id}'


_UNKNOWN_TIER_VERIFY_ADMISSION = '__unknown_tier_verify_admission__'


def _unknown_tier_l1s(queue: EscalationQueue) -> list[str]:
    return [esc.task_id for esc in queue.get_pending() if esc.task_id == _UNKNOWN_TIER_VERIFY_ADMISSION]


def _streak(gate: PriorityGate, queue: EscalationQueue) -> UnknownTierStreak:
    """The unknown-tier streak as harness.py::Harness._unknown_tier_streak builds it."""
    return UnknownTierStreak(
        gate, lookup_wired=True,
        escalate=lambda l1: file_sentinel_l1(queue, l1),
        resolve=lambda sentinel, resolution: resolve_sentinel_l1(queue, sentinel, resolution),
    )


def _failing_three_dot_diff(monkeypatch: pytest.MonkeyPatch, where: Path, head: str) -> Path:
    """Put a ``git`` first on PATH that fails ``main...<head>`` while the returned flag file exists."""
    real_git = shutil.which('git')
    assert real_git is not None
    bin_dir = where / 'failing-git-bin'
    bin_dir.mkdir(parents=True)
    flag = where / 'git-fails'
    flag.touch()
    shim = bin_dir / 'git'
    shim.write_text(
        '#!/bin/sh\n'
        f'if [ -e {shlex.quote(str(flag))} ]; then\n'
        '  for arg in "$@"; do\n'
        f'    if [ "$arg" = {shlex.quote(f"main...{head}")} ]; then echo "injected failure" >&2; exit 1; fi\n'
        '  done\n'
        'fi\n'
        f'exec {shlex.quote(real_git)} "$@"\n'
    )
    shim.chmod(0o755)
    monkeypatch.setenv('PATH', f'{bin_dir}{os.pathsep}{os.environ["PATH"]}')
    return flag


def _footprint_edges(lane: MergeLane) -> list[list[str]]:
    return lane.snapshot()['suffix_conflict_graph']['footprint_edges']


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


def _admission(root: Path, order: AdmissionOrder, *, promote_after_secs: float = 7 * 24 * _HOUR) -> AdmissionPolicy:
    """The admission policy one slot and *order* state, read as verify reads it."""
    return admission_policy(OrchestratorConfig(
        project_root=root, verify_admission_task_slots=1, verify_admission_order=order,
        verify_admission_background_promote_secs=promote_after_secs,
    ))


class _Legs:
    """Verify test legs at one gate's entry; each granted body reports its pick as verify does."""

    def __init__(self, slots_dir: Path, policy: AdmissionPolicy, wiring: AdmissionPriorityWiring) -> None:
        self.gate = gate_for(slots_dir)
        self.policy = policy
        self.wiring = wiring
        self.grants: list[tuple[str, AdmissionGrant]] = []
        self._release = asyncio.Event()
        self._held = asyncio.Event()
        self._running: list[asyncio.Task[None]] = []

    async def hold(self) -> None:
        """Grant a background leg its turn and keep it, so every later leg queues."""
        self._start('head', 'background', None, self._held)
        await wait_responsive(self._held.wait(), label='the head leg granted')

    async def queue(self, label: str, *, role: str = 'task', task_id: str | None = None) -> None:
        depth = self.gate.snapshot().depth
        self._start(label, role, task_id, None)
        await poll_responsive(lambda: self.gate.snapshot().depth == depth + 1, label=f'{label} queued')

    async def drain(self) -> list[str]:
        """Release the head; every queued leg is then granted and leaves at once. Returns the grant order."""
        self._release.set()
        await wait_responsive(asyncio.gather(*self._running), label='every leg granted')
        return [label for label, _ in self.grants if label != 'head']

    async def pass_through(self, label: str, *, role: str = 'task', task_id: str | None = None) -> None:
        """One leg through a free slot: granted at once, its pick reported, then gone."""
        self._start(label, role, task_id, None)
        await wait_responsive(self._running[-1], label=f'{label} granted')

    def grant(self, label: str) -> AdmissionGrant:
        return next(grant for granted, grant in self.grants if granted == label)

    async def aclose(self) -> None:
        """Release the head and cancel every leg still waiting, so none outlives its row."""
        self._release.set()
        for running in self._running:
            running.cancel()
        await asyncio.gather(*self._running, return_exceptions=True)

    def _start(self, label: str, role: str, task_id: str | None, entered: asyncio.Event | None) -> None:
        plan = AdmissionPlan.begin(role=role, task_id=task_id, priority_wiring=self.wiring)

        async def leg() -> None:
            async with self.gate.admit(plan.request(module=label, scope_kind=None), lambda: self.policy) as grant:
                self.grants.append((label, grant))
                report_pick(grant)
                if entered is not None:
                    entered.set()
                    await self._release.wait()

        self._running.append(asyncio.create_task(leg()))


class _Boundary:
    """One row's world: the lane scene, a scheduler over it, and an escalation queue."""

    def __init__(
        self, root: Path, tasks: list[dict[str, Any]], *, starts_hours_ago: float,
        watchdog: StarvationWatchdogConfig | None = None,
    ) -> None:
        self.root = root
        self.scene = _LaneScene(root)
        self.rig = _SchedulerRig(root, self.scene.repo, tasks, starts_hours_ago=starts_hours_ago, watchdog=watchdog)
        self.escalations = EscalationQueue(root / 'esc')
        self.merge_streak = _streak(PriorityGate.MERGE_POOL, self.escalations)
        self.verify_streak = _streak(PriorityGate.VERIFY_ADMISSION, self.escalations)
        self._legs: list[_Legs] = []

    def legs(self, order: AdmissionOrder, *, promote_after_secs: float | None = None) -> _Legs:
        policy = _admission(self.root, order)
        if promote_after_secs is not None:
            policy = dataclasses.replace(policy, promote_after_secs=promote_after_secs)
        wiring = AdmissionPriorityWiring(lookup=self.rig.lookup, note_pick=self.verify_streak.note_pick)
        self._legs.append(_Legs(self.root / 'slots', policy, wiring))
        return self._legs[-1]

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

    async def aclose(self) -> None:
        for legs in self._legs:
            await legs.aclose()
        await self.rig.scheduler.aclose()


class _Worlds:
    """Opens a row's world in its tmp dir and closes it after the row, pass or fail."""

    def __init__(self, root: Path) -> None:
        self._root = root
        self._opened: list[_Boundary] = []

    def open(
        self, tasks: list[dict[str, Any]], *, starts_hours_ago: float = 0.0,
        watchdog: StarvationWatchdogConfig | None = None,
    ) -> _Boundary:
        assert not self._opened, 'one world a row'
        self._opened.append(_Boundary(self._root, tasks, starts_hours_ago=starts_hours_ago, watchdog=watchdog))
        return self._opened[-1]

    async def aclose(self) -> None:
        for world in self._opened:
            await world.aclose()


@pytest_asyncio.fixture
async def worlds(tmp_path: Path) -> AsyncIterator[_Worlds]:
    opened = _Worlds(tmp_path)
    try:
        yield opened
    finally:
        await opened.aclose()


class TestPriorityGatesBoundary:

    async def test_row_01_a_high_tier_is_picked_ahead_of_older_low_tiers(self, worlds: _Worlds) -> None:
        world = worlds.open([
            _task('L1', 'low'), _task('L2', 'low'), _task('L3', 'low'), _task('H', 'high'),
        ])
        await world.rig.tick()
        reqs = [await world.scene.request(tid) for tid in ('L1', 'L2', 'L3', 'H')]

        await world.land_buffered(world.lane(_PRIORITY), reqs)

        first_task, first = world.scene.rows(EventType.merge_dequeued)[0]
        assert first_task == 'H'
        assert first['rank'] == _RANK['high']
        assert sorted(w['task_id'] for w in first['waiting']) == ['L1', 'L2', 'L3']
        picked = (first['rank'], -first['age_secs'])
        for waiting in first['waiting']:
            assert waiting['rank'] == _RANK['low'], waiting
            assert picked <= (waiting['rank'], -waiting['age_secs']), waiting

    async def test_row_02_a_pin_arriving_mid_verify_waits_for_that_verify(self, worlds: _Worlds) -> None:
        world = worlds.open([_task('A', 'low'), _task('B', 'low'), _task('P', 'low')])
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

    async def test_row_04_the_high_lane_goes_ahead_of_a_pin(self, worlds: _Worlds) -> None:
        world = worlds.open([_task('FIX', 'low'), _task('P', 'medium')])
        world.rig.pin('P')
        await world.rig.tick()
        fix = await world.scene.request('FIX', lane='high')
        pinned = await world.scene.request('P')

        await world.land_buffered(world.lane(_PRIORITY), [pinned, fix])

        assert world.scene.picks()[0] == 'FIX'
        assert world.scene.queued('P')['tier'] == 'pinned'

    async def test_row_03_promotion_lifts_a_waiting_request_one_tier_a_period_never_past_high(
        self, worlds: _Worlds,
    ) -> None:
        world = worlds.open([_task('W1', 'low'), _task('W3', 'low')], starts_hours_ago=5)
        world.rig.at(hours_ago=5)
        await world.rig.tick()
        world.rig.store.tasks.extend([_task('C', 'critical'), _task('H', 'high'), _task('M', 'medium')])
        world.rig.at(hours_ago=0)
        await world.rig.tick()
        margin = 120.0
        reqs = [
            await world.scene.request('W1', enqueued_at=time.time() - _HOUR - margin),
            await world.scene.request('W3', enqueued_at=time.time() - 3 * _HOUR - margin),
            *[await world.scene.request(tid) for tid in ('M', 'H', 'C')],
        ]

        await world.land_buffered(world.lane(MergePoolConfig(order='priority', promote_after_secs=_HOUR)), reqs)

        assert world.scene.picks() == ['C', 'W3', 'H', 'W1', 'M']
        w3 = next(row for tid, row in world.scene.rows(EventType.merge_dequeued) if tid == 'W3')
        assert (w3['rank'], w3['base_rank']) == (_RANK['high'], _RANK['low'])

    async def test_row_06_arrival_is_unchanged_and_a_resubmission_keeps_its_seniority(
        self, worlds: _Worlds,
    ) -> None:
        world = worlds.open([_task('A', 'medium'), _task('B', 'medium'), _task('R', 'medium')])
        await world.scene.commit('S.txt', _SHARED)
        await world.rig.tick()
        a = await world.scene.request(
            'A', filename='S.txt', content=_SHARED.replace('line5\n', 'from-A\n'), first_enqueued_at=2000.0,
        )
        b = await world.scene.request('B', first_enqueued_at=3000.0)
        r = await world.scene.request(
            'R', filename='S.txt', content=_SHARED.replace('line15\n', 'from-R\n'), first_enqueued_at=1000.0,
        )

        await world.land_buffered(world.lane(_ARRIVAL), [a, b, r])

        assert world.scene.picks() == ['B', 'R', 'A']
        assert world.scene.queued('R')['first_enqueued_at'] == 1000.0

    async def test_row_14_the_footprint_is_the_branch_own_and_a_git_error_is_a_probe_error(
        self, worlds: _Worlds, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        world = worlds.open([_task(tid, 'medium') for tid in ('L', 'A', 'B', 'C', 'D')])
        await world.scene.commit('S.txt', _SHARED)
        await world.rig.tick()
        a = await world.scene.request('A', filename='a.txt')
        b = await world.scene.request('B', filename='b.txt')
        landed_first = await world.scene.request('L', filename='F.txt')
        lane = world.lane(_PRIORITY)

        async with running_lane(lane):
            await world.submit(landed_first)
            await _landed([landed_first])
            lane.halt_admission('task 9940: A and B wait on a moved main')
            await world.submit(a, b)
            await _buffered(lane, 2)
            await lane.recompute_suffix_conflict_graph()
            assert sorted([a.request_id, b.request_id]) not in _footprint_edges(lane)
            lane.resume_admission()
            await _landed([a, b])

            c = await world.scene.request('C', filename='S.txt', content=_SHARED.replace('line5\n', 'from-C\n'))
            d = await world.scene.request('D', filename='S.txt', content=_SHARED.replace('line15\n', 'from-D\n'))
            flag = _failing_three_dot_diff(monkeypatch, world.root, await world.scene.head_of('C'))
            lane.halt_admission('task 9940: C and D wait while C cannot be probed')
            await world.submit(c, d)
            await _buffered(lane, 2)
            await lane.recompute_suffix_conflict_graph()
            assert sorted([c.request_id, d.request_id]) not in _footprint_edges(lane)
            flag.unlink()
            await lane.recompute_suffix_conflict_graph()
            assert sorted([c.request_id, d.request_id]) in _footprint_edges(lane)

        after_landing = [row for tid, row in world.scene.rows(EventType.merge_dequeued) if tid in {'A', 'B'}]
        assert after_landing[0]['footprint_pair_count'] == 0

    async def test_row_07_the_age_survives_dispatch_re_pend_rewrite_and_restart(
        self, worlds: _Worlds,
    ) -> None:
        world = worlds.open([_task('T', 'medium')], starts_hours_ago=10)
        t0 = world.rig.at(hours_ago=10)
        assert await world.rig.tick() == 'T'
        world.rig.at(hours_ago=8)
        world.rig.scheduler.release('T', requeued=True)
        world.rig.store.set_status('T', 'pending')
        await world.rig.tick()
        world.rig.at(hours_ago=6)
        world.rig.store.find('T')['metadata']['note'] = 'rewritten'
        await world.rig.tick()

        restarted = await world.rig.restart()
        assert restarted.task_priority('T').age_anchor == t0
        req = await world.scene.request('T')
        before = time.time()
        await world.scene.submit(req, restarted.task_priority)
        after = time.time()

        queued = world.scene.queued('T')
        assert queued['age_from'] == 'anchor'
        rounding = 0.001
        assert before - t0.timestamp() - rounding <= queued['age_secs'] <= after - t0.timestamp() + rounding

    async def test_row_08_time_parked_behind_a_dependency_does_not_count(self, worlds: _Worlds) -> None:
        world = worlds.open([_task('D', 'critical'), _task('X', 'medium')], starts_hours_ago=5 * 24)
        month_ago = (world.rig.now - timedelta(days=30)).isoformat()
        world.rig.store.tasks.append(
            _task('Y', 'medium', deps=('D',), pending_since=month_ago, created_at=month_ago),
        )
        world.rig.at(hours_ago=5 * 24)
        assert await world.rig.tick() == 'D'
        world.rig.at(hours_ago=0)
        world.rig.finish('D')
        await world.rig.tick()
        reqs = [await world.scene.request('Y'), await world.scene.request('X')]

        await world.land_buffered(world.lane(_PRIORITY), reqs)

        assert world.scene.picks() == ['X', 'Y']
        assert world.scene.queued('Y')['age_from'] == 'anchor'
        assert world.scene.queued('Y')['age_secs'] < 24 * _HOUR

    async def test_row_09_a_task_without_an_anchor_ages_from_its_first_submission(
        self, worlds: _Worlds,
    ) -> None:
        world = worlds.open([_task('A', 'medium')], starts_hours_ago=3)
        world.rig.at(hours_ago=3)
        await world.rig.tick()
        world.rig.store.tasks.append(_task('C', 'medium'))
        world.rig.at(hours_ago=1)
        await world.rig.tick()
        reqs = [
            await world.scene.request('A'),
            await world.scene.request('U', first_enqueued_at=time.time() - 2 * _HOUR),
            await world.scene.request('C'),
        ]

        await world.land_buffered(world.lane(_PRIORITY), reqs)

        assert world.scene.picks() == ['A', 'U', 'C']
        unanchored = world.scene.queued('U')
        assert (unanchored['age_from'], unanchored['tier']) == ('enqueue', None)

    async def test_row_10_a_cancelled_and_re_pended_task_ages_from_its_new_candidacy(
        self, worlds: _Worlds,
    ) -> None:
        world = worlds.open([_keeper(), _task('T', 'medium')], starts_hours_ago=10)
        world.rig.at(hours_ago=10)
        assert await world.rig.tick() == 'T'
        world.rig.finish('T', 'cancelled')
        world.rig.at(hours_ago=9)
        await world.rig.tick()
        world.rig.store.set_status('T', 'pending')
        world.rig.at(hours_ago=2)
        await world.rig.tick()

        await world.scene.submit(await world.scene.request('T'), world.rig.lookup)

        queued = world.scene.queued('T')
        assert queued['age_from'] == 'anchor'
        assert 2 * _HOUR <= queued['age_secs'] < 3 * _HOUR

    async def test_row_11_an_operator_pin_on_a_running_task_orders_both_gates(
        self, worlds: _Worlds,
    ) -> None:
        world = worlds.open([_keeper(), _task('T', 'low'), _task('C', 'critical')])
        assert await world.rig.tick() == 'C'
        assert await world.rig.tick() == 'T'
        world.rig.pin('T')
        await world.rig.tick()

        legs = world.legs('priority')
        await legs.hold()
        await legs.queue('C', task_id='C')
        await legs.queue('T', task_id='T')
        assert await legs.drain() == ['T', 'C']
        reading = legs.grant('T').reading
        assert reading is not None
        assert (reading.priority.tier, reading.priority.pinned, reading.priority.base_tier) == (
            'pinned', True, 'low',
        )

        reqs = [await world.scene.request('C'), await world.scene.request('T')]
        await world.land_buffered(world.lane(_PRIORITY), reqs)
        first_task, first = world.scene.rows(EventType.merge_dequeued)[0]
        assert (first_task, first['tier'], first['rank']) == ('T', 'pinned', _RANK['pinned'])
        queued = world.scene.queued('T')
        assert (queued['tier'], queued['base_tier']) == ('pinned', 'low')

    async def test_row_21_a_pin_is_honoured_by_a_restarted_scheduler_before_its_first_tick(
        self, worlds: _Worlds,
    ) -> None:
        world = worlds.open([_task(tid, 'low') for tid in ('P', 'L1', 'L2', 'L3')])
        await world.rig.tick()
        world.rig.pin('P')
        await world.rig.scheduler.flush_state_snapshot()
        await world.rig.restart()
        reqs = [await world.scene.request(tid) for tid in ('L1', 'L2', 'L3', 'P')]

        await world.land_buffered(world.lane(_PRIORITY), reqs)

        first_task, first = world.scene.rows(EventType.merge_dequeued)[0]
        assert (first_task, first['tier'], first['rank']) == ('P', 'pinned', _RANK['pinned'])
        assert world.scene.queued('P')['base_tier'] == 'low'

    async def test_row_22_a_paused_scheduler_re_reads_pins_once_a_refresh_period(
        self, worlds: _Worlds,
    ) -> None:
        world = worlds.open([_task('L1', 'low'), _task('L2', 'low')], starts_hours_ago=2)
        world.rig.at(hours_ago=2)
        await world.rig.tick()
        world.rig.store.tasks.append(_task('P', 'low'))
        world.rig.at(hours_ago=0)
        await world.rig.tick()
        world.rig.scheduler.pause('row 22', PauseClass.OPERATOR)
        assert await world.rig.scheduler.acquire_next() is None
        world.rig.pin('P')
        reqs = [await world.scene.request(tid) for tid in ('L1', 'L2', 'P')]
        lane = world.lane(_PRIORITY)
        lane.halt_admission('task 9940: hold the pool while the scheduler is paused')

        def first_listed() -> str:
            return lane.snapshot()['entries'][0]['task_id']

        async with running_lane(lane):
            await world.submit(*reqs)
            await _buffered(lane, 3)
            world.rig.advance(PAUSED_PIN_REFRESH_SECS - 1)
            assert await world.rig.scheduler.acquire_next() is None
            assert first_listed() != 'P'
            world.rig.advance(1)
            assert await world.rig.scheduler.acquire_next() is None
            assert first_listed() == 'P'
            lane.resume_admission()
            await _landed(reqs)

        first_task, first = world.scene.rows(EventType.merge_dequeued)[0]
        assert (first_task, first['tier']) == ('P', 'pinned')

    async def _three_legs(self, worlds: _Worlds, order: AdmissionOrder) -> tuple[_Legs, list[str]]:
        """LO (low), HI (high) and an unpromoted background leg BG, queued in that order behind a held leg."""
        world = worlds.open([_task('LO', 'low'), _task('HI', 'high')])
        await world.rig.tick()
        legs = world.legs(order)
        await legs.hold()
        await legs.queue('LO', task_id='LO')
        await legs.queue('HI', task_id='HI')
        await legs.queue('BG', role='background')
        return legs, await legs.drain()

    async def test_row_12_priority_admits_the_higher_tier_and_counts_no_background_leg(
        self, worlds: _Worlds,
    ) -> None:
        legs, grants = await self._three_legs(worlds, 'priority')

        assert grants == ['HI', 'LO', 'BG']
        assert legs.grant('BG').reading is None

    async def test_row_13_arrival_admits_in_plan_order_and_reads_no_priority(self, worlds: _Worlds) -> None:
        legs, grants = await self._three_legs(worlds, 'arrival')

        assert grants == ['LO', 'HI', 'BG']
        assert all(grant.reading is None for _, grant in legs.grants)

    async def test_row_23_a_promoted_background_leg_ranks_as_the_oldest_high(self, worlds: _Worlds) -> None:
        world = worlds.open([_task('C', 'critical'), _task('HI', 'high'), _task('M', 'medium')])
        await world.rig.tick()
        legs = world.legs('priority', promote_after_secs=0.0)
        await legs.hold()
        await legs.queue('M', task_id='M')
        await legs.queue('HI', task_id='HI')
        await legs.queue('BG', role='background')
        await legs.queue('C', task_id='C')

        assert await legs.drain() == ['C', 'BG', 'HI', 'M']

    async def test_row_25_ten_unknown_tier_picks_file_one_l1(self, worlds: _Worlds) -> None:
        world = worlds.open([_task('KNOWN', 'medium')])
        await world.rig.tick()
        legs = world.legs('priority')
        unknown = iter(f'NEVER{n}' for n in range(1, 16))

        for _ in range(9):
            tid = next(unknown)
            await legs.pass_through(tid, task_id=tid)
        await legs.pass_through('BG', role='background')
        assert _unknown_tier_l1s(world.escalations) == []

        tenth = next(unknown)
        await legs.pass_through(tenth, task_id=tenth)
        assert _unknown_tier_l1s(world.escalations) == [_UNKNOWN_TIER_VERIFY_ADMISSION]

        for tid in unknown:
            await legs.pass_through(tid, task_id=tid)
        assert _unknown_tier_l1s(world.escalations) == [_UNKNOWN_TIER_VERIFY_ADMISSION]


def _ids(entries: tuple[PinQueueEntry, ...]) -> list[str]:
    """The task ids of a snapshot's ``pin_queue``, in its order."""
    return [entry.task_id for entry in entries]


class TestPinTierBoundary:
    """PRD §7 rows 15-20 and 24: a pin reaches its unfinished prerequisites at all three gates."""

    async def test_row_15_a_pin_reaches_its_prerequisite_at_all_three_gates(self, worlds: _Worlds) -> None:
        world = worlds.open([
            _keeper(), _task('A', 'low'), _task('B', 'low', deps=('A',)), _task('C', 'critical'),
        ])
        world.rig.pin('B')
        b_order = world.rig.pin_order_of('B')
        assert b_order is not None

        assert await world.rig.tick() == 'A'
        assert await world.rig.tick() == 'C'
        snapshot = world.rig.snapshot()
        assert (snapshot.effective_priorities['A'], snapshot.base_tiers['A']) == ('pinned', 'low')
        assert snapshot.pin_orders['A'] == b_order
        assert _ids(snapshot.pin_queue) == ['B']
        (acquired,) = [data for tid, data in world.rig.events(EventType.lock_acquired) if tid == 'A']
        assert acquired['priority'] == 'low'

        legs = world.legs('priority')
        await legs.hold()
        await legs.queue('C', task_id='C')
        await legs.queue('A', task_id='A')
        assert await legs.drain() == ['A', 'C']
        reading = legs.grant('A').reading
        assert reading is not None
        priority = reading.priority
        assert (priority.tier, priority.pinned, priority.base_tier, priority.pin_order) == (
            'pinned', False, 'low', b_order,
        )

        reqs = [await world.scene.request('C'), await world.scene.request('A')]
        await world.land_buffered(world.lane(_PRIORITY), reqs)
        assert world.scene.picks()[0] == 'A'
        queued = world.scene.queued('A')
        assert (queued['tier'], queued['base_tier']) == ('pinned', 'low')

    async def test_row_16_pin_order_inside_the_tier_holds_at_the_scheduler_and_both_later_gates(
        self, worlds: _Worlds,
    ) -> None:
        world = worlds.open(
            [_keeper(), _task('X', 'medium'), _task('AB', 'low'), _task('B', 'low', deps=('AB',))],
            starts_hours_ago=2,
        )
        world.rig.at(hours_ago=2)
        assert await world.rig.tick() == 'X', 'AB is first eligible here, two hours before AC'
        world.rig.store.tasks.extend([_task('AC', 'low'), _task('C', 'low', deps=('AC',))])
        world.rig.at(hours_ago=0)
        world.rig.pin('C', pin_order=1)
        world.rig.pin('B', pin_order=2)

        assert [await world.rig.tick(), await world.rig.tick()] == ['AC', 'AB']
        assert {tid: world.rig.snapshot().pin_orders[tid] for tid in ('AC', 'AB')} == {'AC': 1, 'AB': 2}

        legs = world.legs('priority')
        await legs.hold()
        await legs.queue('AB', task_id='AB')
        await legs.queue('AC', task_id='AC')
        assert await legs.drain() == ['AC', 'AB']

        reqs = [await world.scene.request('AB'), await world.scene.request('AC')]
        await world.land_buffered(world.lane(_PRIORITY), reqs)
        assert world.scene.picks() == ['AC', 'AB']
        ab, ac = world.scene.queued('AB'), world.scene.queued('AC')
        assert (ab['tier'], ac['tier']) == ('pinned', 'pinned')
        assert ab['age_secs'] > ac['age_secs'] + _HOUR, 'age alone would put AB first'

    async def test_row_17_three_lock_blocked_prerequisites_share_one_pin_reservation(
        self, worlds: _Worlds,
    ) -> None:
        holders = {f'H{n}': f'h{n}.py' for n in (1, 2, 3)}
        world = worlds.open([_keeper(), *(_task(tid, 'medium', files=[f]) for tid, f in holders.items())])
        assert {await world.rig.tick() for _ in holders} == set(holders)
        prerequisites = ('A1', 'A2', 'A3')
        world.rig.store.tasks.extend([
            _task('A1', 'high', files=['h1.py']), _task('A2', 'medium', files=['h2.py']),
            _task('A3', 'low', files=['h3.py']), _task('B', 'low', deps=prerequisites),
        ])
        world.rig.pin('B')

        assert await world.rig.tick() is None
        snapshot = world.rig.snapshot()
        assert len(snapshot.pin_reservations) == 1, snapshot.pin_reservations
        assert set(snapshot.pin_reservations) <= set(prerequisites)
        assert {tid: snapshot.pin_orders[tid] for tid in prerequisites} == dict.fromkeys(
            prerequisites, world.rig.pin_order_of('B'),
        )
        assert {tid: snapshot.effective_priorities[tid] for tid in prerequisites} == dict.fromkeys(
            prerequisites, 'pinned',
        )

    async def test_row_18_a_waiting_pin_does_not_stop_the_score_top_accruing_its_skips(
        self, worlds: _Worlds,
    ) -> None:
        world = worlds.open([
            _keeper(), _task('HA', 'medium', files=['a.py']), _task('HC', 'medium', files=['c.py']),
        ])
        assert {await world.rig.tick(), await world.rig.tick()} == {'HA', 'HC'}
        b = _task('B', 'low', deps=('A',), files=['b.py'])
        world.rig.store.tasks.extend([
            _task('A', 'low', files=['a.py']), b, _task('C', 'critical', files=['c.py']), _task('L1', 'low'),
        ])
        world.rig.pin('B')

        assert await world.rig.tick() == 'L1', 'a fresh low wins while the pinned-tier A waits for a.py'
        world.rig.store.tasks.append(_task('A2', 'low'))
        b['dependencies'].append('A2')
        assert await world.rig.tick() == 'A2', 'a pinned-tier candidate wins'

        snapshot = world.rig.snapshot()
        assert snapshot.effective_priorities['A'] == 'pinned'
        assert snapshot.effective_priorities['A2'] == 'pinned', 'A2 went out in the pinned tier, not the scored loop'
        assert dict(snapshot.skip_counts) == {'C': 2}

    async def test_row_19_a_recorded_pin_queue_is_tried_in_that_order(self, worlds: _Worlds) -> None:
        tiers = {'P1': 'low', 'P2': 'critical', 'P3': 'polish', 'P4': 'high'}
        world = worlds.open([_keeper(), *(_task(tid, tier) for tid, tier in tiers.items())])
        for tid in tiers:
            world.rig.pin(tid)
        world.rig.overrides.reorder_pin_queue(str(world.rig.project_root), ['P3', 'P1', 'P4', 'P2'])
        recorded = _ids(world.rig.snapshot().pin_queue)
        assert recorded == ['P3', 'P1', 'P4', 'P2']

        assert [await world.rig.tick() for _ in tiers] == recorded

    async def test_row_19b_park_blocked_pins_borrow_in_pin_order(self, worlds: _Worlds) -> None:
        world = worlds.open([_keeper()], starts_hours_ago=30)
        for n in range(3):
            await world.rig.hold(f'M{n}', 'm.py', 60)
        for n in range(3):
            await world.rig.hold(f'G{n}', 'g.py', _HOUR)
        world.rig.store.tasks.append(_task('G', 'medium', files=['g.py']))
        assert await world.rig.tick() == 'G'
        world.rig.store.tasks.append(_task('Q', 'high', files=['m.py', 'g.py']))
        world.rig.reserve_now('Q')
        assert await world.rig.tick() is None
        assert set(world.rig.snapshot().parks) == {'Q'}
        world.rig.store.tasks.extend([
            _task('P1', 'low', files=['m.py']), _task('P2', 'critical', files=['m.py']),
        ])
        world.rig.pin('P1', pin_order=1)
        world.rig.pin('P2', pin_order=2)
        world.rig.advance(30)

        assert await world.rig.tick() == 'P1', 'pin order, not score order, decides which pin borrows'
        (granted,) = world.rig.events(EventType.park_backfill_granted)
        assert granted[0] == 'P1'
        assert (granted[1]['park_owners'], granted[1]['predicted_hold']) == (['Q'], 60.0)

    async def test_row_20_pinned_is_refused_by_every_store_that_could_hold_it(
        self, worlds: _Worlds, tmp_path: Path,
    ) -> None:
        world = worlds.open([_keeper(), _task('T', 'low')])
        assert await world.rig.tick() == 'T'
        root = str(world.rig.project_root)
        with pytest.raises(OverrideValidationError, match=r'pinned=True'):
            world.rig.overrides.set_override(root, 'T', boost_tier='pinned')
        assert 'T' not in world.rig.overrides.get_overrides(root)
        assert await world.rig.tick() is None
        snapshot = world.rig.snapshot()
        assert (snapshot.effective_priorities['T'], snapshot.base_tiers['T']) == ('low', 'low')

        store_root = str(tmp_path / 'task-store')
        async with AsyncExitStack() as opened:
            backend = SqliteTaskBackend(TaskmasterConfig(project_root=store_root), task_metadata_enforce=True)
            await backend.start()
            opened.push_async_callback(backend.close)
            event_buffer = EventBuffer(db_path=tmp_path / 'task-events.db')
            await event_buffer.initialize()
            opened.push_async_callback(event_buffer.close)
            ticket_store = TicketStore(tmp_path / 'tickets.db')
            await ticket_store.initialize()
            opened.push_async_callback(ticket_store.close)
            interceptor = TaskInterceptor(
                backend, None, event_buffer, ticket_store=ticket_store,
                prefix_registry=ProjectPrefixRegistry(project_to_root={resolve_project_id(store_root): store_root}),
            )
            opened.push_async_callback(interceptor.close)

            submitted = await interceptor.submit_task(
                store_root, title='Pinned at birth', description='Stores the effective-only tier.', priority='pinned',
            )
            assert submitted['error'] == 'pinned_priority_refused', submitted
            assert 'set_task_priority_override(pinned=True)' in submitted['hint']
            assert (await backend.get_tasks(store_root))['tasks'] == []

            created = await backend.add_task(
                project_root=store_root, title='Low', description='A stored low tier.', priority='low',
            )
            task_id = str(created['id'])
            updated = await interceptor.update_task(task_id, store_root, priority='pinned')
            assert updated['error'] == 'pinned_priority_refused', updated
            assert 'set_task_priority_override(pinned=True)' in updated['hint']
            assert (await backend.get_task(task_id, store_root))['priority'] == 'low'

    async def test_row_24_an_inherited_prerequisite_is_never_auto_pinned_and_its_refusals_are_not_counted(
        self, worlds: _Worlds,
    ) -> None:
        world = worlds.open(
            [
                _task('H', 'critical', files=['x.py', 'a.py']), _task('X', 'medium', files=['x.py']),
                _task('A', 'low', files=['a.py']), _task('B', 'low', deps=('A',), files=['b.py']),
            ],
            starts_hours_ago=80, watchdog=StarvationWatchdogConfig(skip_threshold=3),
        )
        rig = world.rig
        rig.at(hours_ago=80)
        assert await rig.tick() == 'H'
        rig.at(hours_ago=0)
        rig.pin('X', pin_order=1)
        rig.pin('B', pin_order=2)
        rig.store.tasks.append(_task('T', 'critical', files=['a.py']))
        fresh = (f'L{n}' for n in itertools.count(1))

        async def low_wins() -> None:
            tid = next(fresh)
            rig.store.tasks.append(_task(tid, 'low'))
            assert await rig.tick() == tid
            rig.finish(tid)

        def detections_of_a() -> list[dict[str, Any]]:
            return [data for tid, data in rig.events(EventType.starvation_detected) if tid == 'A']

        threshold = rig.watchdog.skip_threshold
        for _ in range(4 * threshold):
            await low_wins()
        snapshot = rig.snapshot()
        assert snapshot.effective_priorities['A'] == 'pinned'
        assert set(snapshot.pin_reservations) == {'X'}
        assert detections_of_a() == []
        assert 'A' not in rig.overrides.get_overrides(str(rig.project_root))
        assert [
            tid for tid, row in rig.overrides.get_pin_queue(str(rig.project_root))
            if row.source is OverrideSource.STARVATION_WATCHDOG
        ] == []

        rig.unpin('B')
        for _ in range(threshold):
            await low_wins()
        assert detections_of_a() == [], 'no refusal met in the pinned tier was counted'
        await low_wins()
        (detected,) = detections_of_a()
        assert (detected['gate'], detected['lock_refusals']) == ('lock_refused', threshold)
