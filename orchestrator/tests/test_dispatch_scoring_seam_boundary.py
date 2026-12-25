"""The dispatch-scoring and lock seam end to end: plans/scheduler-dispatch-scoring-and-lock-layer-prd.md §6, rows 1, 2, 6 and 8.

One world drives every row in ONE test: a real fused-memory ``SqliteTaskBackend``
behind the MCP wire, one real ``Scheduler`` lineage with its lock table, a real
override store, eligibility clock, event store and escalation queue, and
injected wall and monotonic clocks. Every ``pending_since`` anchor is stamped by
the backend's own status write at the rig's wall time, so rows 1 and 2 read the
anchor fused-memory wrote rather than a hand-built one.

Row 7 is not here: it was dropped with θ by the 2026-12-01 ruling.
"""
from __future__ import annotations

import itertools
import json
from collections import Counter
from collections.abc import AsyncIterator, Mapping
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any, NamedTuple

import pytest
import pytest_asyncio
from _git_fixtures import seed_repo
from _orch_helpers import HermeticMcpSession
from escalation.queue import EscalationQueue
from fused_memory.backends.sqlite_task_backend import SqliteTaskBackend
from fused_memory.config.schema import TaskmasterConfig
from shared.pin_vocab import OverrideSource
from shared.scheduler_overrides import OverrideStore
from shared.scheduler_state import SchedulerStateSnapshot
from shared.task_timestamp import format_task_timestamp
from shared.task_transitions import ActorClass

from orchestrator.config import OrchestratorConfig, PsiAdmissionConfig, StarvationWatchdogConfig
from orchestrator.eligibility_clock import EligibilityClockStore
from orchestrator.event_store import EventStore, EventType
from orchestrator.scheduler import Scheduler
from orchestrator.starvation_watchdog import AUTO_PIN_CAP_SENTINEL

pytestmark = [pytest.mark.asyncio, pytest.mark.medium, pytest.mark.usefixtures('forbid_live_mcp')]

T0 = datetime(2026, 10, 1, tzinfo=UTC)
FLOOR = 259200.0
_HOUR = 3600.0
_MONO_AT_T0 = 1_000_000.0


async def test_the_dispatch_scoring_seam_end_to_end(world: _SeamWorld) -> None:
    await _rows_1_and_2(world)
    await _row_8(world)
    era_one = await _row_6_across_a_restart(world)
    _assert_every_release_matches_an_acquire(world, era_one)


async def _rows_1_and_2(world: _SeamWorld) -> None:
    """Rows 1 and 2: the pending_since fused-memory stamped decides dispatch order."""
    for name in ('B', 'A', 'C', 'D', 'E'):
        await world.add(name, 'medium', f'{name.lower()}.py')
    await _row_1_a_requeue_keeps_the_anchor(world)
    await _row_2_only_a_cancel_resets_the_anchor(world)


async def _row_1_a_requeue_keeps_the_anchor(world: _SeamWorld) -> None:
    await world.pend('A')
    world.advance(_HOUR)
    await world.pend('B')
    assert await world.tick() == 'A', 'B has the smaller id, so only its older anchor puts A first'

    world.advance(_HOUR)
    await world.requeue('A')
    assert await world.anchor_of('A') == format_task_timestamp(T0), 'fused-memory kept the anchor'

    world.advance(10 * _HOUR)
    assert await world.tick() == 'A', 'a reset anchor would make A younger than B'
    assert await world.tick() == 'B'
    await world.finish('A')
    await world.finish('B')


async def _row_2_only_a_cancel_resets_the_anchor(world: _SeamWorld) -> None:
    world.advance(_HOUR)
    t1 = world.now
    await world.pend('C')
    await world.pend('D')
    world.advance(_HOUR)
    await world.pend('E')
    world.advance(_HOUR)
    await world.cancel('C')
    await world.block('D')
    world.advance(_HOUR)
    await world.reopen('C')
    await world.pend('D')

    assert await world.anchor_of('C') == format_task_timestamp(t1 + timedelta(hours=3))
    assert await world.anchor_of('D') == format_task_timestamp(t1)
    assert await _drain(world, 3) == ['D', 'E', 'C'], (
        'an un-reset C would go first (same anchor as D, smaller id); a reset D would land last'
    )


async def _row_8(world: _SeamWorld) -> None:
    """Row 8: backfill through a real park admits only what fits the park's gap."""
    await _a_reserve_now_park_behind_a_long_holder(world)
    await _backfill_admits_the_sampled_fit_and_refuses_the_sample_less(world)
    await _an_over_age_park_lends_nothing(world)
    await world.finish('G')
    assert await world.tick() == 'Q', 'the park assembles once its holder releases'
    await world.finish('Q')
    assert await _drain_until_idle(world) == ['Z', 'N2'], 'score order once nothing is parked'


async def _a_reserve_now_park_behind_a_long_holder(world: _SeamWorld) -> None:
    """m.py holds run 60s and g.py holds 10h, all real spans; G holds g.py and Q parks behind it."""
    for n in (1, 2, 3):
        await world.hold(f'M{n}', 'm.py', 60)
    for n in (1, 2, 3):
        await world.hold(f'G{n}', 'g.py', 10 * _HOUR)
    await world.add('G', 'medium', 'g.py')
    await world.pend('G')
    assert await world.tick() == 'G'
    await world.add('Q', 'high', 'g.py', 'm.py', 'z.py')
    await world.pend('Q')
    world.reserve_now('Q')
    assert await world.tick() is None
    assert set(world.snapshot().parks) == {world.id_of('Q')}


async def _backfill_admits_the_sampled_fit_and_refuses_the_sample_less(world: _SeamWorld) -> None:
    world.advance(30)
    await world.add('Z', 'high', 'z.py')
    await world.pend('Z')
    await world.add('N', 'medium', 'm.py')
    await world.pend('N')

    assert await world.tick() == 'N', 'Z ranks above N, so the scan refuses the sample-less Z first'
    [(task_id, grant)] = world.events(EventType.park_backfill_granted)
    assert task_id == world.id_of('N')
    assert (grant['park_owners'], grant['predicted_hold'], grant['safety_factor'], grant['admission_bound']) == (
        [world.id_of('Q')], 60.0, 2.5, 150.0,
    )
    assert grant['provable_assembly_delay'] > 150.0, grant
    assert await world.status_of('Z') == 'pending', 'a candidate with no hold history is refused'


async def _an_over_age_park_lends_nothing(world: _SeamWorld) -> None:
    world.advance(60)
    await world.finish('N')
    world.advance(_HOUR)
    await world.add('N2', 'medium', 'm.py')
    await world.pend('N2')

    assert await world.tick() is None, "Q's park is older than backfill_max_park_age_secs"
    assert len(world.events(EventType.park_backfill_granted)) == 1


async def _row_6_across_a_restart(world: _SeamWorld) -> _LockBooks:
    """Row 6: the watchdog fires on a durable eligibility age across a restart, behind the operator pins and under its cap.

    Returns era 1's lock books, taken as the process dies.
    """
    became_candidate = await _operator_pins_and_a_seed_holder(world)
    world.advance(40 * _HOUR)
    era_one = world.lock_books()
    restarted_at = await _restart_holding_s(world)
    await _w_fires_on_its_era_one_eligibility_age(world, became_candidate, restarted_at)
    await _the_cap_turns_w2_away(world, restarted_at)
    await world.finish('S')
    return era_one


async def _operator_pins_and_a_seed_holder(world: _SeamWorld) -> datetime:
    """Two blocked operator pins, S holding hot.py, and W waiting on it; returns when W became a candidate."""
    for name in ('OP1', 'OP2'):
        await world.add(name, 'medium', f'{name.lower()}.py')
        await world.block(name)
    for name in ('OP1', 'OP2'):
        world.pin(name)
    await world.add('S', 'critical', 'hot.py')
    await world.pend('S')
    assert await world.tick() == 'S'
    await world.add('W', 'medium', 'hot.py')
    await world.pend('W')
    assert await world.tick() is None, 'S holds hot.py'
    return world.now


async def _restart_holding_s(world: _SeamWorld) -> datetime:
    """The process dies holding S's lock; the startup requeue puts S back and era 2 dispatches it again."""
    anchor = await world.anchor_of('S')
    await world.restart()
    await world.requeue_in_flight()
    assert await world.anchor_of('S') == anchor, 'the startup requeue keeps the anchor (row 1 at the restart)'
    restarted_at = world.now
    await world.add('W2', 'medium', 'hot.py')
    await world.pend('W2')
    assert await world.tick() == 'S'
    return restarted_at


async def _w_fires_on_its_era_one_eligibility_age(
    world: _SeamWorld, became_candidate: datetime, restarted_at: datetime,
) -> None:
    _advance_to(world, became_candidate + timedelta(seconds=FLOOR + 1))
    await world.add('Y', 'high', 'hot.py')
    await world.pend('Y')
    [event] = await _low_winner_scans_until_detected(world, 'W')
    fired_at = world.now

    assert (event['gate'], event['auto_pinned'], event['source'], event['pin_order']) == (
        'lock_refused', True, 'starvation_watchdog', 3,
    ), event
    assert event['eligible_age_secs'] >= FLOOR
    assert event['eligible_age_secs'] > (fired_at - restarted_at).total_seconds(), 'the age is older than era 2'
    assert {'module': 'hot.py', 'owner': world.id_of('S'), 'kind': 'held'} in event['blockers']
    queue = world.pin_queue()
    assert [(name, order, source) for name, order, source, _ in queue] == [
        ('OP1', 1, OverrideSource.OPERATOR),
        ('OP2', 2, OverrideSource.OPERATOR),
        ('W', 3, OverrideSource.STARVATION_WATCHDOG),
    ]
    assert queue[2][3] == fired_at + timedelta(seconds=world.config.starvation_watchdog.auto_pin_ttl_secs)


async def _the_cap_turns_w2_away(world: _SeamWorld, restarted_at: datetime) -> None:
    """At a cap of one W holds the only watchdog pin; S has no live claimant, so the cohort alarms."""
    _advance_to(world, restarted_at + timedelta(seconds=FLOOR + 1))
    [capped] = await _low_winner_scans_until_detected(world, 'W2')

    assert (capped['disposition'], capped['auto_pinned']) == ('cap_reached', False), capped
    assert [name for name, _, source, _ in world.pin_queue() if source is OverrideSource.STARVATION_WATCHDOG] == ['W']
    [cap_l1] = world.escalations.get_by_task(AUTO_PIN_CAP_SENTINEL, status='pending', level=1)
    assert f"task {world.id_of('W2')}" in cap_l1.detail, cap_l1.detail


async def _low_winner_scans_until_detected(world: _SeamWorld, name: str) -> list[dict[str, Any]]:
    """Scans a fresh low wins, until *name* has a starvation_detected event: at most skip_threshold + 1."""
    for _ in range(world.config.starvation_watchdog.skip_threshold + 1):
        await world.low_winner_scan()
        if detected := _detections(world, name):
            return detected
    return _detections(world, name)


def _detections(world: _SeamWorld, name: str) -> list[dict[str, Any]]:
    return [data for task_id, data in world.events(EventType.starvation_detected) if task_id == world.id_of(name)]


def _advance_to(world: _SeamWorld, instant: datetime) -> None:
    world.advance((instant - world.now).total_seconds())


def _assert_every_release_matches_an_acquire(world: _SeamWorld, era_one: _LockBooks) -> None:
    """Per era, acquisitions minus releases is exactly what the era still held at its end; nothing is released twice."""
    era_two = world.lock_books()
    for era, books in (('era 1', era_one), ('era 2', era_two)):
        over_released = books.released - books.acquired
        assert not over_released, f'{era} released more often than it acquired: {over_released}'
    assert dict(era_one.held) == {world.id_of('S'): ('hot.py',)}, 'era 1 died holding S'
    assert era_one.acquired - era_one.released == _held_pairs(era_one.held)
    assert era_two.acquired[(world.id_of('S'), 'hot.py')] == 1, "era 2 re-acquired S's lock, so its books are not empty"
    assert era_two.acquired - era_two.released == Counter()
    assert dict(era_two.held) == {}


def _held_pairs(held: Mapping[str, tuple[str, ...]]) -> Counter[tuple[str, str]]:
    return Counter((task_id, key) for task_id, keys in held.items() for key in keys)


async def _drain_until_idle(world: _SeamWorld) -> list[str]:
    """Dispatch and finish until a tick dispatches nothing."""
    order: list[str] = []
    while (name := await world.tick()) is not None:
        order.append(name)
        await world.finish(name)
    return order


async def _drain(world: _SeamWorld, ticks: int) -> list[str]:
    """*ticks* dispatches in a row, each finished before the next tick."""
    order: list[str] = []
    for _ in range(ticks):
        name = await world.tick()
        assert name is not None, f'tick {len(order) + 1} dispatched nothing after {order}'
        order.append(name)
        await world.finish(name)
    return order


# ---------------------------------------------------------------------------
# The world: a real task store behind the MCP wire, and one scheduler lineage
# ---------------------------------------------------------------------------


class _BackendSession(HermeticMcpSession):
    """The scheduler's MCP wire, answered from a real fused-memory task store."""

    def __init__(self, backend: SqliteTaskBackend, root: str) -> None:
        super().__init__()
        self._backend = backend
        self._root = root

    async def call_tool(self, name: str, arguments: dict, timeout: float = 30) -> dict:
        if name == 'get_tasks':
            tasks = await self._backend.get_tasks(
                self._root, statuses=arguments.get('statuses'), fields=arguments.get('fields'),
            )
            return self._envelope(json.dumps(tasks))
        if name == 'get_statuses':
            statuses = await self._backend.get_statuses(self._root, arguments.get('ids'))
            return self._envelope(json.dumps({'statuses': statuses}))
        return await super().call_tool(name, arguments, timeout)


class _LockBooks(NamedTuple):
    """One era's lock events, counted per (task id, module), and what the scheduler held at the era's end."""

    acquired: Counter[tuple[str, str]]
    released: Counter[tuple[str, str]]
    held: Mapping[str, tuple[str, ...]]


class _SeamWorld:
    """One real Scheduler over a real task store, on-disk stores in *tmp* and virtual clocks.

    Tasks are named by title and mapped to the ids the backend assigns. Every
    status write goes through the backend at the rig's wall time, so the
    backend's own stamp writes each ``pending_since``. Both clocks start at
    ``T0`` and only move forward together.
    """

    def __init__(self, tmp: Path, repo: Path, backend: SqliteTaskBackend) -> None:
        self.tmp = tmp
        self.root = str(repo)
        self.backend = backend
        self.wall = [T0]
        self.mono = [_MONO_AT_T0]
        self.overrides = OverrideStore(tmp / 'scheduler_overrides.db')
        self.escalations = EscalationQueue(tmp / 'esc')
        self.era = 1
        self.event_store = self._era_store()
        self.config = OrchestratorConfig(
            project_root=repo,
            max_per_module=1,
            psi_admission=PsiAdmissionConfig(enabled=False),
            starvation_watchdog=StarvationWatchdogConfig(
                skip_threshold=3, idle_secs=FLOOR, idle_only_secs=FLOOR,
                auto_pin_max_concurrent=1, auto_pin_ttl_secs=10 * FLOOR,
            ),
        )
        self._session = _BackendSession(backend, self.root)
        self._ids: dict[str, str] = {}
        self._names: dict[str, str] = {}
        self._lows = itertools.count(1)
        self.scheduler = self._build()

    def _era_store(self) -> EventStore:
        return EventStore(self.tmp / 'runs.db', run_id=f'era-{self.era}')

    def _build(self) -> Scheduler:
        scheduler = Scheduler(
            self.config,
            event_store=self.event_store,
            mcp_session=self._session,
            time_source=lambda: self.mono[0],
            wall_time_source=lambda: self.wall[0],
            override_store=self.overrides,
            eligibility_clock_store=EligibilityClockStore(self.tmp / 'scheduler_eligibility.db'),
            state_snapshot_path=self.tmp / 'scheduler_state.json',
        )
        scheduler.escalation_queue = self.escalations
        scheduler.finish_startup()
        return scheduler

    @property
    def now(self) -> datetime:
        return self.wall[0]

    def advance(self, secs: float) -> datetime:
        assert secs >= 0, f'the rig clocks only move forward: {secs}'
        self.wall[0] += timedelta(seconds=secs)
        self.mono[0] += secs
        return self.wall[0]

    def id_of(self, name: str) -> str:
        return self._ids[name]

    async def add(self, name: str, priority: str, *files: str) -> str:
        """Create *name* ``deferred``: a non-pending insert carries no anchor yet."""
        created = await self.backend.add_task(
            project_root=self.root, title=name, priority=priority,
            metadata=json.dumps({'files': list(files)}), status='deferred',
        )
        task_id = str(created['id'])
        self._ids[name] = task_id
        self._names[task_id] = name
        return task_id

    async def _write(self, task_id: str, status: str, *, reopen_reason: str | None = None) -> None:
        result = await self.backend.set_task_status(
            task_id, status, self.root, pending_since_now=format_task_timestamp(self.now),
            actor=ActorClass.HUMAN, reopen_reason=reopen_reason,
        )
        assert result.get('success') is not False, result

    async def pend(self, name: str) -> None:
        await self._write(self.id_of(name), 'pending')

    async def reopen(self, name: str) -> None:
        """Re-pend a terminal (cancelled) task: the backend refuses a terminal exit without a reason."""
        await self._write(self.id_of(name), 'pending', reopen_reason='seam rig: re-pend a cancelled task')

    async def cancel(self, name: str) -> None:
        await self._write(self.id_of(name), 'cancelled')

    async def block(self, name: str) -> None:
        await self._write(self.id_of(name), 'blocked')

    async def tick(self) -> str | None:
        """One tick; a dispatched task is claimed ``in-progress`` as its workflow would, and named."""
        assignment = await self.scheduler.acquire_next()
        if assignment is None:
            return None
        await self._write(assignment.task_id, 'in-progress')
        return self._names[assignment.task_id]

    async def requeue(self, name: str) -> None:
        await self._write(self.id_of(name), 'pending')
        self.scheduler.release(self.id_of(name), requeued=True)

    async def finish(self, name: str) -> None:
        """The status lands before the locks are released (PRD INV-6)."""
        await self._write(self.id_of(name), 'done')
        self.scheduler.release(self.id_of(name))

    async def anchor_of(self, name: str) -> str:
        task = await self.backend.get_task(self.id_of(name), self.root)
        return task['metadata']['pending_since']

    async def status_of(self, name: str) -> str:
        return (await self.backend.get_statuses(self.root, [self.id_of(name)]))[self.id_of(name)]

    async def hold(self, name: str, file: str, secs: float) -> None:
        """Dispatch a fresh medium task on *file*, hold it *secs*, then finish it: one real hold span."""
        await self.add(name, 'medium', file)
        await self.pend(name)
        assert await self.tick() == name, f'{name} should dispatch to open its hold span'
        self.advance(secs)
        await self.finish(name)

    def reserve_now(self, name: str) -> None:
        self.overrides.set_override(self.root, self.id_of(name), reserve_now=True)

    def snapshot(self) -> SchedulerStateSnapshot:
        return self.scheduler.get_state_snapshot()

    def events(self, event_type: EventType) -> list[tuple[str, dict[str, Any]]]:
        """This era's events of *event_type*, as (task id, payload)."""
        return [(row['task_id'], row['data']) for row in self.event_store.fetch_events_by_type(event_type)]

    def pin(self, name: str) -> None:
        self.overrides.set_override(self.root, self.id_of(name), pinned=True)

    def pin_queue(self) -> list[tuple[str, int | None, OverrideSource, datetime | None]]:
        """The stored pin queue as (name, pin_order, source, ttl_until), in pin order."""
        return [
            (self._names[task_id], row.pin_order, row.source, row.ttl_until)
            for task_id, row in self.overrides.get_pin_queue(self.root)
        ]

    async def restart(self) -> None:
        """Process death: nothing is released. A new era's Scheduler opens over the same stores and task store."""
        await self.scheduler.aclose()
        self.era += 1
        self.event_store = self._era_store()
        self.scheduler = self._build()

    async def requeue_in_flight(self) -> None:
        """The startup reconciler's shape: every in-progress task is written back to pending."""
        in_flight = (await self.backend.get_tasks(self.root, statuses=['in-progress']))['tasks']
        for task in in_flight:
            await self._write(str(task['id']), 'pending')

    def lock_books(self) -> _LockBooks:
        """This era's lock events as (task id, module) counts, and what the scheduler holds now."""
        return _LockBooks(
            acquired=self._lock_pairs(EventType.lock_acquired),
            released=self._lock_pairs(EventType.lock_released),
            held=self.snapshot().held_by_task,
        )

    def _lock_pairs(self, event_type: EventType) -> Counter[tuple[str, str]]:
        return Counter((task_id, module) for task_id, data in self.events(event_type) for module in data['modules'])

    async def low_winner_scan(self) -> None:
        """One scan a fresh low on its own file wins, below everything else; it is finished at once."""
        name = f'L{next(self._lows)}'
        await self.add(name, 'low', f'free/{name.lower()}.py')
        await self.pend(name)
        assert await self.tick() == name, f'the fresh low {name} should win this scan'
        await self.finish(name)


@pytest_asyncio.fixture
async def world(tmp_path: Path) -> AsyncIterator[_SeamWorld]:
    repo = seed_repo(tmp_path / 'repo')
    backend = SqliteTaskBackend(TaskmasterConfig(project_root=str(repo)), task_metadata_enforce=True)
    await backend.start()
    try:
        seam = _SeamWorld(tmp_path, repo, backend)
        try:
            yield seam
        finally:
            await seam.scheduler.aclose()
    finally:
        await backend.close()
