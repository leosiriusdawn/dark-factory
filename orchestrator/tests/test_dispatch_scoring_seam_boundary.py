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

import json
from collections.abc import AsyncIterator
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import pytest
import pytest_asyncio
from _git_fixtures import seed_repo
from _orch_helpers import HermeticMcpSession
from escalation.queue import EscalationQueue
from fused_memory.backends.sqlite_task_backend import SqliteTaskBackend
from fused_memory.config.schema import TaskmasterConfig
from shared.scheduler_overrides import OverrideStore
from shared.scheduler_state import SchedulerStateSnapshot
from shared.task_timestamp import format_task_timestamp

from orchestrator.config import OrchestratorConfig, PsiAdmissionConfig, StarvationWatchdogConfig
from orchestrator.eligibility_clock import EligibilityClockStore
from orchestrator.event_store import EventStore, EventType
from orchestrator.scheduler import Scheduler

pytestmark = [pytest.mark.asyncio, pytest.mark.medium, pytest.mark.usefixtures('forbid_live_mcp')]

T0 = datetime(2026, 10, 1, tzinfo=UTC)
FLOOR = 259200.0
_HOUR = 3600.0
_MONO_AT_T0 = 1_000_000.0


async def test_the_dispatch_scoring_seam_end_to_end(world: _SeamWorld) -> None:
    await _rows_1_and_2(world)
    await _row_8(world)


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
    await world.pend('C')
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

    async def _write(self, task_id: str, status: str) -> None:
        result = await self.backend.set_task_status(
            task_id, status, self.root, pending_since_now=format_task_timestamp(self.now),
        )
        assert result.get('success') is not False, result

    async def pend(self, name: str) -> None:
        await self._write(self.id_of(name), 'pending')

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
