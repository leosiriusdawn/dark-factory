"""PinJournalProjector: the pin journal projected exactly once into runs.db."""

from __future__ import annotations

import json
import logging
import sqlite3
from collections import Counter
from contextlib import closing
from datetime import UTC, datetime, timedelta
from pathlib import Path
from unittest.mock import AsyncMock

import pytest
from _orch_helpers import HermeticMcpSession
from _scheduler_owner import Schedulers
from _scheduler_owner import schedulers as schedulers
from escalation.queue import EscalationQueue
from shared.pin_vocab import PinActor
from shared.scheduler_overrides import OverrideStore

from orchestrator.config import OrchestratorConfig, PsiAdmissionConfig, StarvationWatchdogConfig
from orchestrator.event_store import EventStore
from orchestrator.pause_policy import PauseClass
from orchestrator.pin_journal import PIN_JOURNAL_SENTINEL, PinJournalProjector
from orchestrator.scheduler import Scheduler
from orchestrator.sentinel_l1 import open_sentinel_l1s

_T0 = datetime(2026, 9, 1, 12, 0, tzinfo=UTC)
_PROJECT = '/proj'
_PIN_TYPES = (
    'task_pinned', 'task_unpinned', 'pin_queue_reordered', 'pin_owner_changed',
    'pin_journal_checkpoint', 'pin_dispatch_cohort',
)


class _Clock:
    def __init__(self, at: datetime) -> None:
        self.at = at

    def __call__(self) -> datetime:
        return self.at

    def advance(self, delta: timedelta) -> None:
        self.at += delta


class _Rig:
    def __init__(self, tmp_path: Path) -> None:
        self.clock = _Clock(_T0)
        self.store = OverrideStore(tmp_path / 'scheduler_overrides.db', clock=self.clock)
        self.events = EventStore(tmp_path / 'runs.db', 'run-1')
        self.queue = EscalationQueue(tmp_path / 'escalations')
        self.projector = self.new_projector()

    def new_projector(self) -> PinJournalProjector:
        return PinJournalProjector(self.clock, failure_alert_threshold=3)

    async def tick(self, projector: PinJournalProjector | None = None) -> None:
        await (projector or self.projector).tick(
            self.store.journal, self.events, _PROJECT, self.queue,
        )

    def pin_events(self) -> list[dict]:
        placeholders = ', '.join('?' for _ in _PIN_TYPES)
        with closing(sqlite3.connect(self.events.db_path)) as conn:
            rows = conn.execute(
                'SELECT event_type, task_id, timestamp, data FROM events '
                f'WHERE event_type IN ({placeholders}) ORDER BY id',
                _PIN_TYPES,
            ).fetchall()
        return [
            {'event_type': t, 'task_id': task, 'timestamp': ts, 'data': json.loads(d)}
            for t, task, ts, d in rows
        ]

    def of_type(self, event_type: str) -> list[dict]:
        return [e for e in self.pin_events() if e['event_type'] == event_type]

    def transitions(self) -> list[dict]:
        return [e for e in self.pin_events() if 'seq' in e['data']]

    def journal_seqs(self) -> list[int]:
        return [e.seq for e in self.store.journal.pending(_PROJECT, after_seq=0, limit=10_000).entries]


def _sql(db_path: Path, statement: str) -> None:
    with closing(sqlite3.connect(db_path)) as conn:
        conn.execute(statement)
        conn.commit()


@pytest.fixture
def rig(tmp_path: Path) -> _Rig:
    return _Rig(tmp_path)


@pytest.mark.asyncio
class TestProjection:
    async def test_one_event_per_journal_row_plus_a_checkpoint(self, rig: _Rig) -> None:
        rig.store.set_override(_PROJECT, 'A', pinned=True, actor=PinActor.FUSED_MEMORY)
        rig.store.set_override(_PROJECT, 'B', pinned=True)
        rig.store.reorder_pin_queue(_PROJECT, ['B', 'A'])
        rig.store.clear_override(_PROJECT, 'A')
        rig.clock.advance(timedelta(minutes=1))

        await rig.tick()

        got = [
            (e['event_type'], e['task_id'], e['data']['seq'], e['data']['kind'],
             e['data']['after_source'], e['data']['reason'], e['timestamp'])
            for e in rig.transitions()
        ]
        at = _T0.isoformat()
        assert got == [
            ('task_pinned', 'A', 1, 'pinned', 'operator', 'operator_set', at),
            ('task_pinned', 'B', 2, 'pinned', 'operator', 'operator_set', at),
            ('pin_queue_reordered', 'A', 3, 'reordered', 'operator', 'operator_reorder', at),
            ('pin_queue_reordered', 'B', 4, 'reordered', 'operator', 'operator_reorder', at),
            ('task_unpinned', 'A', 5, 'unpinned', None, 'operator_clear', at),
        ]
        (checkpoint,) = rig.of_type('pin_journal_checkpoint')
        assert checkpoint['data']['members'] == [
            {'task_id': 'B', 'source': 'operator', 'pin_order': 1},
        ]
        assert rig.store.journal.sync_state(_PROJECT).synced_seq == 5

    async def test_a_quiet_tick_adds_nothing_and_a_restart_adds_one_checkpoint(
        self, rig: _Rig,
    ) -> None:
        rig.store.set_override(_PROJECT, 'A', pinned=True)
        await rig.tick()
        before = len(rig.pin_events())
        await rig.tick()
        assert len(rig.pin_events()) == before

        rig.clock.advance(timedelta(minutes=1))
        await rig.tick(rig.new_projector())
        assert len(rig.of_type('pin_journal_checkpoint')) == 2
        assert len(rig.transitions()) == 1

    async def test_a_failed_sync_marker_replays_without_duplicates(
        self, rig: _Rig, caplog: pytest.LogCaptureFixture,
    ) -> None:
        rig.store.set_override(_PROJECT, 'A', pinned=True)
        rig.store.set_override(_PROJECT, 'B', pinned=True)
        _sql(
            rig.store.db_path,
            'CREATE TRIGGER no_sync BEFORE UPDATE OF synced_seq ON pin_queue_meta '
            "BEGIN SELECT RAISE(ABORT, 'sync marker down'); END",
        )
        with caplog.at_level(logging.WARNING, logger='orchestrator.pin_journal'):
            await rig.tick()
        assert rig.projector.consecutive_failures == 1
        assert 'sync marker down' in caplog.text
        assert len(rig.transitions()) == 2

        _sql(rig.store.db_path, 'DROP TRIGGER no_sync')
        await rig.tick()

        assert rig.projector.consecutive_failures == 0
        ids = Counter(e['data']['mutation_id'] for e in rig.pin_events())
        assert set(ids.values()) == {1}
        assert len(rig.transitions()) == 2
        assert rig.store.journal.sync_state(_PROJECT).synced_seq == 2

    async def test_each_tick_projects_at_most_the_batch_limit(self, rig: _Rig) -> None:
        ids = [f'T{i:03d}' for i in range(150)]
        for tid in ids:
            rig.store.set_override(_PROJECT, tid, pinned=True)
        rig.store.reorder_pin_queue(_PROJECT, list(reversed(ids)))
        assert len(rig.journal_seqs()) == 300

        await rig.tick()
        assert len(rig.transitions()) == 256
        await rig.tick()
        assert len(rig.transitions()) == 300

    async def test_a_journal_gap_resets_the_marker_and_checkpoints(self, rig: _Rig) -> None:
        rig.store.set_override(_PROJECT, 'A', pinned=True)
        rig.store.set_override(_PROJECT, 'B', pinned=True)
        await rig.tick()
        _sql(rig.store.db_path, f"DELETE FROM pin_transitions WHERE project_root = '{_PROJECT}'")

        await rig.tick()

        checkpoints = rig.of_type('pin_journal_checkpoint')
        assert [c['data']['synced_seq'] for c in checkpoints] == [2, 0]
        assert rig.store.journal.sync_state(_PROJECT).synced_seq == 0

    async def test_dispatch_cohorts_are_projected_and_marked(self, rig: _Rig) -> None:
        rig.store.set_override(_PROJECT, 'A', pinned=True)
        at = _T0 + timedelta(minutes=3)
        rig.store.settle_dispatch(_PROJECT, 'A', dispatched_at=at, actor=PinActor.ORCHESTRATOR)

        await rig.tick()

        (cohort,) = rig.of_type('pin_dispatch_cohort')
        assert (cohort['task_id'], cohort['timestamp']) == ('A', at.isoformat())
        assert (cohort['data']['source'], cohort['data']['pin_order']) == ('operator', 1)
        assert rig.store.journal.pending(_PROJECT, after_seq=0, limit=10).cohorts == ()


@pytest.mark.asyncio
class TestRetention:
    async def test_old_synced_rows_are_pruned_at_most_hourly(self, rig: _Rig) -> None:
        for tid in ('A', 'B', 'C'):
            rig.store.set_override(_PROJECT, tid, pinned=True)
        rig.clock.at = _T0 + timedelta(days=100)

        await rig.tick()
        assert rig.journal_seqs() == [3]

        rig.clock.at = _T0
        rig.store.set_override(_PROJECT, 'D', pinned=True)
        rig.clock.at = _T0 + timedelta(days=100, minutes=10)
        await rig.tick()
        assert rig.journal_seqs() == [3, 4]

        rig.clock.advance(timedelta(hours=2))
        await rig.tick()
        assert rig.journal_seqs() == [4]


@pytest.mark.asyncio
class TestFailureAlert:
    async def test_a_failure_streak_files_one_l1_and_recovery_resolves_it(
        self, rig: _Rig,
    ) -> None:
        rig.store.set_override(_PROJECT, 'A', pinned=True)
        _sql(
            rig.events.db_path,
            'CREATE TRIGGER events_down BEFORE INSERT ON events '
            "BEGIN SELECT RAISE(ABORT, 'events down'); END",
        )
        for _ in range(2):
            await rig.tick()
        assert PIN_JOURNAL_SENTINEL not in open_sentinel_l1s(rig.queue)

        for _ in range(3):
            await rig.tick()
        open_l1s = rig.queue.get_by_task(PIN_JOURNAL_SENTINEL, status='pending')
        assert len(open_l1s) == 1
        assert open_l1s[0].category == 'infra_issue'

        _sql(rig.events.db_path, 'DROP TRIGGER events_down')
        await rig.tick()

        assert rig.queue.get_by_task(PIN_JOURNAL_SENTINEL, status='pending') == []
        assert len(rig.transitions()) == 1


def test_the_sentinel_is_registered() -> None:
    from escalation.models import Sentinel

    assert Sentinel(PIN_JOURNAL_SENTINEL) is Sentinel.PIN_JOURNAL_SYNC


# ---------------------------------------------------------------------------
# Part 2: the Scheduler projects the journal; its tick diff emits no pin event
# ---------------------------------------------------------------------------


def _task(tid: str, status: str = 'blocked') -> dict:
    return {
        'id': tid, 'title': f'Task {tid}', 'status': status, 'dependencies': [],
        'metadata': {'files': [f'{tid}/src.py']}, 'priority': 'medium',
    }


class _SchedulerRig:
    """A real Scheduler over a real OverrideStore and EventStore.

    Tasks are 'blocked' unless a test says otherwise: active, so their pins
    are not garbage-collected as missing, and never dispatched.
    """

    def __init__(self, schedulers: Schedulers, tmp_path: Path, store: OverrideStore | None = None) -> None:
        config = OrchestratorConfig(
            project_root=tmp_path, max_per_module=1,
            psi_admission=PsiAdmissionConfig(enabled=False),
            starvation_watchdog=StarvationWatchdogConfig(enabled=False),
        )
        self.root = str(config.project_root)
        self.store = store or OverrideStore(tmp_path / 'scheduler_overrides.db')
        self.events = EventStore(tmp_path / 'runs.db', 'run-1')
        self.tasks: dict[str, dict] = {}
        self.scheduler = schedulers.own(Scheduler(
            config, self.events,
            mcp_session=HermeticMcpSession(),
            override_store=self.store,
        ))

        async def get_tasks(*, statuses=None, **_: object) -> list[dict]:
            wanted = None if statuses is None else set(statuses)
            return [dict(t) for t in self.tasks.values() if wanted is None or t['status'] in wanted]

        async def get_statuses(ids: list[str] | None = None) -> tuple[dict[str, str], None]:
            return {
                tid: t['status'] for tid, t in self.tasks.items() if ids is None or tid in ids
            }, None

        self.scheduler.get_tasks = AsyncMock(side_effect=get_tasks)
        self.scheduler.get_statuses = AsyncMock(side_effect=get_statuses)
        self.scheduler.finish_startup()

    def add(self, *tasks: dict) -> None:
        for task in tasks:
            self.tasks[task['id']] = task

    async def tick(self):
        return await self.scheduler.acquire_next()

    def rows(self, *event_types: str) -> list[dict]:
        placeholders = ', '.join('?' for _ in event_types)
        with closing(sqlite3.connect(self.events.db_path)) as conn:
            rows = conn.execute(
                'SELECT event_type, task_id, data FROM events '
                f'WHERE event_type IN ({placeholders}) ORDER BY id',
                event_types,
            ).fetchall()
        return [{'event_type': t, 'task_id': task, 'data': json.loads(d)} for t, task, d in rows]

    def pin_rows(self) -> list[dict]:
        return self.rows('task_pinned', 'task_unpinned', 'pin_queue_reordered', 'pin_owner_changed')

    def journal_len(self) -> int:
        return len(self.store.journal.pending(self.root, after_seq=0, limit=10_000).entries)


@pytest.mark.asyncio
class TestSchedulerProjection:
    async def test_pin_events_are_exactly_the_projected_ones(
        self, schedulers: Schedulers, tmp_path: Path,
    ) -> None:
        rig = _SchedulerRig(schedulers, tmp_path)
        rig.add(_task('A'), _task('B'))
        await rig.tick()
        rig.store.set_override(rig.root, 'A', pinned=True)
        await rig.tick()
        rig.store.set_override(rig.root, 'B', pinned=True)
        await rig.tick()
        rig.store.reorder_pin_queue(rig.root, ['B', 'A'])
        await rig.tick()
        rig.store.clear_override(rig.root, 'A', field='pinned')
        await rig.tick()
        rig.store.set_override(rig.root, 'B', boost_tier='high')
        await rig.tick()
        await rig.tick()

        pin_rows = rig.pin_rows()
        assert len(pin_rows) == rig.journal_len() == 5
        for row in pin_rows:
            assert row['data']['mutation_id']
            assert {'before_source', 'after_source'} <= row['data'].keys()
        (boost,) = rig.rows('priority_override_set')
        assert boost['task_id'] == 'B'
        assert 'mutation_id' not in boost['data']

    async def test_a_pin_written_before_start_is_projected_on_the_first_tick(
        self, schedulers: Schedulers, tmp_path: Path,
    ) -> None:
        store = OverrideStore(tmp_path / 'scheduler_overrides.db')
        store.set_override(str(tmp_path), 'A', pinned=True, actor=PinActor.FUSED_MEMORY)
        rig = _SchedulerRig(schedulers, tmp_path, store)
        rig.add(_task('A'))

        await rig.tick()

        (pinned,) = rig.rows('task_pinned')
        assert pinned['task_id'] == 'A'
        assert (pinned['data']['actor'], pinned['data']['seq']) == ('fused-memory', 1)

    async def test_replaying_the_projection_recomposes_the_queue(
        self, schedulers: Schedulers, tmp_path: Path,
    ) -> None:
        rig = _SchedulerRig(schedulers, tmp_path)
        rig.add(_task('A'), _task('B'), _task('C'), _task('W'))
        for tid in ('A', 'B'):
            rig.store.set_override(rig.root, tid, pinned=True)
        await rig.tick()
        rig.store.reorder_pin_queue(rig.root, ['B', 'A'])
        rig.store.create_watchdog_pin(
            rig.root, 'W', ttl_until=datetime.now(UTC) + timedelta(days=1),
        )
        await rig.tick()
        rig.store.clear_override(rig.root, 'A', field='pinned')
        rig.store.set_override(rig.root, 'C', pinned=True)
        rig.store.pin_main_health_fix(rig.root, 'W')
        await rig.tick()

        orders: dict[str, int] = {}
        for row in rig.pin_rows():
            data = row['data']
            if data['kind'] in ('pinned', 'reordered', 'owner_changed'):
                orders[row['task_id']] = data['after_order']
            elif data['kind'] in ('unpinned', 'terminal_gc'):
                orders.pop(row['task_id'], None)
        recomposed = sorted(orders, key=orders.__getitem__)
        assert recomposed == [tid for tid, _ in rig.store.get_pin_queue(rig.root)]
        assert recomposed == ['W', 'B', 'C']

    async def test_a_watchdog_pinned_dispatch_projects_its_cohort(
        self, schedulers: Schedulers, tmp_path: Path,
    ) -> None:
        rig = _SchedulerRig(schedulers, tmp_path)
        rig.add(_task('W', status='pending'))
        rig.store.create_watchdog_pin(
            rig.root, 'W', ttl_until=datetime.now(UTC) + timedelta(days=1),
        )

        assignment = await rig.tick()
        assert assignment is not None and assignment.task_id == 'W'
        rig.tasks['W']['status'] = 'in-progress'
        await rig.tick()

        (cohort,) = rig.rows('pin_dispatch_cohort')
        assert (cohort['task_id'], cohort['data']['source']) == ('W', 'starvation_watchdog')
        assert 'W' not in rig.store.get_overrides(rig.root)
        assert rig.pin_rows()[-1]['data']['reason'] == 'dispatch_release'

    async def test_terminal_gc_projects_the_terminal_status(
        self, schedulers: Schedulers, tmp_path: Path,
    ) -> None:
        rig = _SchedulerRig(schedulers, tmp_path)
        rig.add(_task('D'), _task('C'), _task('K'))
        for tid in ('D', 'C'):
            rig.store.set_override(rig.root, tid, pinned=True)
        await rig.tick()
        rig.tasks['D']['status'] = 'done'
        rig.tasks['C']['status'] = 'cancelled'

        await rig.tick()
        await rig.tick()

        gc = {
            row['task_id']: (row['data']['kind'], row['data']['terminal_status'])
            for row in rig.rows('task_unpinned')
        }
        assert gc == {'D': ('terminal_gc', 'done'), 'C': ('terminal_gc', 'cancelled')}

    async def test_a_paused_scheduler_projects_nothing_until_resumed(
        self, schedulers: Schedulers, tmp_path: Path,
    ) -> None:
        rig = _SchedulerRig(schedulers, tmp_path)
        rig.add(_task('A'))
        rig.store.set_override(rig.root, 'A', pinned=True)
        rig.scheduler.pause('test', PauseClass.OPERATOR)

        await rig.tick()
        assert rig.pin_rows() == []

        rig.scheduler.resume(PauseClass.OPERATOR)
        await rig.tick()
        assert [row['task_id'] for row in rig.rows('task_pinned')] == ['A']
