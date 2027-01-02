"""The per-task runaway cap on unblock_auto investigations, through ``refuse_over_cap``.

The ledger, the escalation queue and the merge-faithful metadata backend are
real, so each case asserts on what a trip left behind, not on the calls it made.
"""

from __future__ import annotations

import logging
import sqlite3
from collections.abc import AsyncIterator
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
from unittest.mock import MagicMock, patch

import pytest
import pytest_asyncio
from _workflow_helpers import FakeMetadataBackend
from escalation.models import Escalation
from escalation.queue import EscalationQueue
from shared.cost_store import CostStore

from orchestrator import b3_gate, unblock_auto_cap
from orchestrator.config import UnblockAutoConfig
from orchestrator.event_store import EventStore, EventType
from orchestrator.unblock_auto_cap import refuse_over_cap

pytestmark = pytest.mark.medium

TASK = '644'
NOW = datetime(2026, 12, 2, 12, 0, tzinfo=UTC)
BLOCK_REASON = 'Steward re-escalated to human'


class CapScene:
    """One blocked task, its real cost ledger and escalation queue, and the gate over them."""

    def __init__(self, root: Path, ledger: CostStore) -> None:
        self.worktree = str(root)
        self.ledger = ledger
        self.backend = FakeMetadataBackend()
        self.queue = EscalationQueue(root / 'esc')
        self.events = MagicMock(spec=EventStore)

    async def investigated(
        self, count: int = 1, *, cost_usd: float, at: datetime, **attempt: Any,
    ) -> None:
        """Record *count* investigations of the task, *cost_usd* each, completed at *at*."""
        for _ in range(count):
            await self.ledger.save_invocation(
                run_id='r', task_id=TASK, project_id='p', account_name='a', model='sonnet',
                role='unblock_auto', cost_usd=cost_usd, input_tokens=None, output_tokens=None,
                cache_read_tokens=None, cache_create_tokens=None, duration_ms=1, capped=False,
                started_at=at.isoformat(), completed_at=at.isoformat(), **attempt,
            )

    async def block(self, *, now: datetime = NOW, **overrides: Any) -> bool:
        """Put one block of the task to the gate; True when its investigation is refused."""
        collaborators: dict[str, Any] = {
            'cost_store': self.ledger,
            'scheduler': self.backend,
            'event_store': self.events,
            'escalation_queue': self.queue,
            'metadata': self.backend.blob,
            **overrides,
        }
        return await refuse_over_cap(
            task_id=TASK,
            project_id='p',
            worktree=self.worktree,
            block_reason=BLOCK_REASON,
            cfg=UnblockAutoConfig(),
            now=now,
            **collaborators,
        )

    @property
    def latch(self) -> dict[str, Any]:
        return self.backend.blob['x_unblock_auto_cap']

    @property
    def proposals(self) -> list[dict[str, Any]]:
        return self.backend.blob.get('dry_run_proposals', [])

    def filed(self) -> list[Escalation]:
        return self.queue.get_by_task(TASK)

    def refusals(self) -> list[dict[str, Any]]:
        """The keyword arguments of every event emitted, each asserted to be a phase_skipped."""
        calls = self.events.emit.call_args_list
        assert all(call.args == (EventType.phase_skipped,) for call in calls)
        return [dict(call.kwargs) for call in calls]


@pytest_asyncio.fixture
async def scene(tmp_path: Path) -> AsyncIterator[CapScene]:
    async with CostStore(tmp_path / 'runs.db') as ledger:
        yield CapScene(tmp_path, ledger)


@pytest.mark.asyncio
class TestUnderTheCaps:
    async def test_a_task_under_both_caps_is_investigated_and_leaves_no_trace(self, scene: CapScene):
        await scene.investigated(14, cost_usd=0.2, at=NOW - timedelta(hours=1))

        assert await scene.block() is False

        assert scene.backend.update_task_calls == []
        assert scene.filed() == []
        assert scene.refusals() == []

    async def test_investigations_older_than_the_window_do_not_count(self, scene: CapScene):
        await scene.investigated(15, cost_usd=0.1, at=NOW - timedelta(hours=24, seconds=1))

        assert await scene.block() is False


@pytest.mark.asyncio
class TestTrip:
    async def test_the_fifteenth_investigation_in_a_day_latches_the_task(self, scene: CapScene):
        await scene.investigated(15, cost_usd=0.1, at=NOW - timedelta(hours=1))

        assert await scene.block() is True

        latch = scene.backend.blob['x_unblock_auto_cap']
        assert latch['latched'] is True
        assert latch['investigations_in_window'] == 15
        assert latch['cost_usd'] == pytest.approx(1.5)
        assert latch['last_block_reason'] == BLOCK_REASON
        assert datetime.fromisoformat(latch['tripped_at']) == NOW

    async def test_a_trip_files_one_blocking_l1_the_latch_names(self, scene: CapScene):
        await scene.investigated(15, cost_usd=0.1, at=NOW - timedelta(hours=1))

        await scene.block()

        [record] = scene.filed()
        assert record.id == scene.latch['escalation_id']
        assert record.status == 'pending'
        assert record.level == 1
        assert record.severity == 'blocking'
        assert record.category == 'unblock_auto_cap_exceeded'
        assert record.project_id == 'p'
        for fact in ('15 investigations', '24 h', 'USD 1.50', BLOCK_REASON):
            assert fact in record.detail

    async def test_a_trip_appends_an_entry_that_b3_never_acts_on(
        self, scene: CapScene, tmp_path: Path,
    ):
        await scene.investigated(15, cost_usd=0.1, at=NOW - timedelta(hours=1))

        await scene.block()

        [entry] = scene.proposals
        assert entry['status'] == 'cap_exceeded'
        assert entry['risk_label'] == 'human-review-required'
        assert entry['files_referenced'] == []
        assert entry['block_reason'] == BLOCK_REASON
        verdict = b3_gate.check_proposal(entry, worktree=str(tmp_path), category=None)
        assert verdict['verdict'] == b3_gate.ABORT

    async def test_a_trip_emits_one_refusal_event(self, scene: CapScene):
        await scene.investigated(15, cost_usd=0.1, at=NOW - timedelta(hours=1))

        await scene.block()

        [refusal] = scene.refusals()
        assert refusal['task_id'] == TASK
        assert refusal['role'] == 'unblock_auto'
        assert refusal['phase'] == 'blocked'
        assert refusal['data'] == {
            'reason': 'dry_run_cap_exceeded',
            'tripped': True,
            'investigations_in_window': 15,
            'window_hours': 24,
            'cost_usd': pytest.approx(1.5),
            'max_investigations': 15,
            'budget_usd': 12.0,
            'block_reason': BLOCK_REASON,
            'escalation_id': scene.latch['escalation_id'],
        }

    async def test_the_budget_trips_on_spend_of_any_age_and_any_attempt(self, scene: CapScene):
        long_ago = NOW - timedelta(days=30)
        await scene.investigated(2, cost_usd=5.0, at=long_ago)
        await scene.investigated(
            cost_usd=1.5, at=long_ago, invocation_id='inv-1', attempt=1, returned=False,
        )
        await scene.investigated(
            cost_usd=0.5, at=long_ago, invocation_id='inv-1', attempt=2, returned=True,
        )

        assert await scene.block() is True

        assert scene.latch['latched'] is True
        assert scene.latch['investigations_in_window'] == 0
        assert scene.latch['cost_usd'] == pytest.approx(12.0)


@pytest.mark.asyncio
class TestLatchedTask:
    @pytest.mark.parametrize('ledger_readable', [True, False])
    async def test_a_later_block_is_refused_without_a_second_record(
        self, scene: CapScene, ledger_readable: bool,
    ):
        await scene.investigated(15, cost_usd=0.1, at=NOW - timedelta(hours=1))
        await scene.block()
        tripped = dict(scene.backend.blob)
        next_week = NOW + timedelta(days=7)

        overrides = {} if ledger_readable else {'cost_store': None}
        assert await scene.block(now=next_week, **overrides) is True

        assert scene.backend.blob == tripped
        assert len(scene.filed()) == 1
        trip, later = (refusal['data'] for refusal in scene.refusals())
        assert (trip['tripped'], later['tripped']) == (True, False)
        assert later['escalation_id'] == trip['escalation_id']
        assert not {'investigations_in_window', 'cost_usd'} & later.keys()


@pytest.mark.asyncio
class TestDegradedCollaborators:
    async def test_an_unreadable_ledger_lets_the_investigation_run(
        self, scene: CapScene, caplog: pytest.LogCaptureFixture,
    ):
        ledger = MagicMock(spec=CostStore)
        ledger.task_role_usage.side_effect = sqlite3.OperationalError('database is locked')

        with caplog.at_level(logging.WARNING, logger=unblock_auto_cap.__name__):
            assert await scene.block(cost_store=ledger) is False

        assert TASK in caplog.text
        assert scene.backend.update_task_calls == []

    async def test_an_unread_task_over_the_cap_is_refused_but_never_tripped(
        self, scene: CapScene,
    ):
        await scene.investigated(15, cost_usd=1.0, at=NOW - timedelta(hours=1))
        await scene.block()
        tripped = dict(scene.backend.blob)

        assert await scene.block(metadata=None) is True

        assert scene.backend.blob == tripped
        assert len(scene.filed()) == 1
        last = scene.refusals()[-1]['data']
        assert last['tripped'] is False
        assert last['investigations_in_window'] == 15
        assert last['escalation_id'] is None

    async def test_an_unread_task_under_the_caps_is_investigated(self, scene: CapScene):
        assert await scene.block(metadata=None) is False

    async def test_a_trip_with_no_queue_still_latches(self, scene: CapScene):
        await scene.investigated(15, cost_usd=0.1, at=NOW - timedelta(hours=1))

        assert await scene.block(escalation_queue=None) is True

        assert scene.latch['latched'] is True
        assert scene.latch['escalation_id'] is None
        assert scene.proposals[-1]['status'] == 'cap_exceeded'
        assert len(scene.refusals()) == 1

    async def test_a_refused_latch_write_refuses_the_spawn_and_files_nothing(
        self, scene: CapScene,
    ):
        scene.backend = FakeMetadataBackend.refusing(TASK)
        await scene.investigated(15, cost_usd=0.1, at=NOW - timedelta(hours=1))

        assert await scene.block() is True

        assert len(scene.backend.update_task_calls) == 1
        assert scene.backend.blob == {}
        assert scene.filed() == []
        [refusal] = scene.refusals()
        assert refusal['data']['tripped'] is False
        assert refusal['data']['escalation_id'] is None

    async def test_a_trip_that_gets_no_record_id_leaves_the_next_block_to_trip(
        self, scene: CapScene,
    ):
        """A latch naming no record could not be released by resolving the one filed."""
        await scene.investigated(15, cost_usd=0.1, at=NOW - timedelta(hours=1))

        with patch.object(scene.queue, 'make_id', side_effect=OSError('disk full')):
            assert await scene.block() is True

        assert scene.backend.blob == {}
        assert scene.filed() == []
        [refusal] = scene.refusals()
        assert refusal['data']['tripped'] is False
        assert refusal['data']['investigations_in_window'] == 15
        assert refusal['data']['escalation_id'] is None

        assert await scene.block() is True

        [record] = scene.filed()
        assert scene.latch['latched'] is True
        assert scene.latch['escalation_id'] == record.id
        assert scene.refusals()[-1]['data']['tripped'] is True

    async def test_a_trip_whose_filing_raises_stays_latched(
        self, scene: CapScene, caplog: pytest.LogCaptureFixture,
    ):
        await scene.investigated(15, cost_usd=0.1, at=NOW - timedelta(hours=1))

        with (
            patch.object(scene.queue, 'submit', side_effect=OSError('disk full')),
            caplog.at_level(logging.WARNING, logger=unblock_auto_cap.__name__),
        ):
            assert await scene.block() is True

        assert scene.latch['latched'] is True
        assert scene.proposals[-1]['status'] == 'cap_exceeded'
        assert scene.filed() == []
        assert TASK in caplog.text
        assert await scene.block() is True

    async def test_a_trip_filed_as_a_closed_record_stays_latched(
        self, scene: CapScene, caplog: pytest.LogCaptureFixture,
    ):
        """The filer closes an eval-lane filing as it writes it, and that close is nobody's ruling."""
        scene.worktree = '/src/dark-factory-eval-worktrees/cell'
        await scene.investigated(15, cost_usd=0.1, at=NOW - timedelta(hours=1))

        with caplog.at_level(logging.WARNING, logger=unblock_auto_cap.__name__):
            assert await scene.block() is True

        [record] = scene.filed()
        assert record.id == scene.latch['escalation_id']
        assert record.status != 'pending'
        assert TASK in caplog.text

        assert await scene.block(now=datetime.now(UTC) + timedelta(seconds=1)) is True

        assert scene.latch['latched'] is True
        assert len(scene.filed()) == 1


def _cleared(at: str | None) -> dict[str, Any]:
    """The metadata a human writes to clear the cap, as OPERATIONS.md spells it."""
    latch: dict[str, Any] = {'latched': False, 'cleared_by': 'human:leo'}
    return {'x_unblock_auto_cap': latch if at is None else {**latch, 'cleared_at': at}}


@pytest.mark.asyncio
class TestLatchRelease:
    """Only a human or an L2 resolution releases the latch, and a release starts both counts afresh.

    ``EscalationQueue.resolve`` stamps the wall clock, so the cases that close a
    record block at real times around that stamp.
    """

    async def _trip(self, scene: CapScene) -> str:
        """Trip the cap now, and return the id of the escalation that reports it."""
        now = datetime.now(UTC)
        await scene.investigated(15, cost_usd=1.0, at=now - timedelta(hours=1))
        assert await scene.block(now=now) is True
        return scene.latch['escalation_id']

    def _after(self, record: Escalation | None) -> datetime:
        assert record is not None
        assert record.resolved_at is not None
        return datetime.fromisoformat(record.resolved_at) + timedelta(seconds=1)

    async def test_a_human_clear_starts_both_counts_afresh(self, scene: CapScene):
        cleared_at = NOW - timedelta(hours=2)
        scene.backend = FakeMetadataBackend(_cleared(cleared_at.isoformat()))
        await scene.investigated(15, cost_usd=20 / 15, at=cleared_at - timedelta(hours=1))
        await scene.investigated(cost_usd=0.1, at=cleared_at + timedelta(hours=1))

        assert await scene.block() is False

    async def test_all_spend_since_the_clear_counts_against_the_budget(self, scene: CapScene):
        scene.backend = FakeMetadataBackend(_cleared((NOW - timedelta(days=3)).isoformat()))
        await scene.investigated(cost_usd=5.0, at=NOW - timedelta(days=4))
        await scene.investigated(cost_usd=12.0, at=NOW - timedelta(days=2))

        assert await scene.block() is True

        assert scene.latch['investigations_in_window'] == 0
        assert scene.latch['cost_usd'] == pytest.approx(12.0)

    @pytest.mark.parametrize(
        'cleared_at',
        [
            pytest.param(None, id='missing'),
            pytest.param('yesterday', id='unparseable'),
            pytest.param((NOW - timedelta(hours=2)).replace(tzinfo=None).isoformat(), id='naive'),
            pytest.param((NOW + timedelta(days=1)).isoformat(), id='future'),
        ],
    )
    async def test_an_unusable_clear_time_counts_the_lifetime_spend(
        self, scene: CapScene, cleared_at: str | None,
    ):
        scene.backend = FakeMetadataBackend(_cleared(cleared_at))
        await scene.investigated(4, cost_usd=5.0, at=NOW - timedelta(days=30))

        assert await scene.block() is True

        assert scene.latch['latched'] is True
        assert scene.latch['cost_usd'] == pytest.approx(20.0)

    async def test_resolving_the_trip_at_l2_releases_the_latch(self, scene: CapScene):
        trip_id = await self._trip(scene)
        scene.queue.park(trip_id, 'for a human')
        resolved = scene.queue.resolve(trip_id, 'let it look again', resolution_class='actionable')

        assert await scene.block(now=self._after(resolved)) is False

        assert resolved is not None
        assert scene.latch['latched'] is False
        assert scene.latch['cleared_at'] == resolved.resolved_at
        assert trip_id in scene.latch['cleared_by']

    async def test_resolving_the_l2_over_the_trip_releases_the_latch(self, scene: CapScene):
        trip_id = await self._trip(scene)
        l2_id = scene.queue.submit(Escalation(
            id=scene.queue.make_id(TASK), task_id=TASK, agent_role='escalation-watcher',
            severity='blocking', category='unblock_auto_cap_exceeded', summary='one cluster',
            level=2, members=[trip_id],
        ))
        scene.queue.resolve(l2_id, 'let it look again', resolution_class='actionable')
        member = scene.queue.get(trip_id)

        assert await scene.block(now=self._after(member)) is False

        assert scene.latch['latched'] is False
        assert l2_id in scene.latch['cleared_by']

    @pytest.mark.parametrize(
        'closer',
        [
            pytest.param({'resolved_by': 'interactive'}, id='attended-seat'),
            pytest.param(
                {'resolved_by': 'some-agent', 'ruled_by_human': True}, id='human-ruling',
            ),
        ],
    )
    async def test_a_human_close_at_l1_releases_the_latch(
        self, scene: CapScene, closer: dict[str, Any],
    ):
        trip_id = await self._trip(scene)
        resolved = scene.queue.resolve(trip_id, 'let it look again', **closer)

        assert await scene.block(now=self._after(resolved)) is False

        assert scene.latch['latched'] is False

    @pytest.mark.parametrize(
        'resolved_by',
        ['escalation-watcher-auto', f'claude-task-{TASK}-steward', 'harness-orphan-reaper'],
    )
    async def test_an_automated_close_at_l1_keeps_the_latch(
        self, scene: CapScene, resolved_by: str,
    ):
        trip_id = await self._trip(scene)
        resolved = scene.queue.resolve(trip_id, 'predicate stale', resolved_by=resolved_by)

        assert await scene.block(now=self._after(resolved)) is True

        assert scene.latch['latched'] is True
        assert [record.id for record in scene.filed()] == [trip_id]

    async def test_a_dismissal_keeps_the_latch(self, scene: CapScene):
        trip_id = await self._trip(scene)
        scene.queue.park(trip_id, 'for a human')
        dismissed = scene.queue.resolve(
            trip_id, 'leave it', dismiss=True, resolved_by='interactive', resolution_class='benign',
        )

        assert await scene.block(now=self._after(dismissed)) is True

        assert scene.latch['latched'] is True

    async def test_a_released_task_trips_again_on_new_usage(self, scene: CapScene):
        trip_id = await self._trip(scene)
        resolved = scene.queue.resolve(trip_id, 'let it look again', resolved_by='interactive')
        released = self._after(resolved)
        assert await scene.block(now=released) is False

        await scene.investigated(15, cost_usd=0.1, at=released)
        assert await scene.block(now=released + timedelta(minutes=1)) is True

        assert len(scene.filed()) == 2
        assert scene.latch['latched'] is True
        assert scene.latch['escalation_id'] != trip_id
        assert scene.latch['cost_usd'] == pytest.approx(1.5)

    async def test_a_close_stamped_after_the_block_began_releases_only_the_next_block(
        self, scene: CapScene,
    ):
        trip_id = await self._trip(scene)
        resolved = scene.queue.resolve(trip_id, 'let it look again', resolved_by='interactive')
        released = self._after(resolved)

        assert await scene.block(now=released - timedelta(seconds=2)) is True
        assert len(scene.filed()) == 1

        assert await scene.block(now=released) is False

    async def test_a_release_that_cannot_be_recorded_stays_refused(self, scene: CapScene):
        trip_id = await self._trip(scene)
        resolved = scene.queue.resolve(trip_id, 'let it look again', resolved_by='interactive')
        scene.backend.refusal = FakeMetadataBackend.refusing(TASK).refusal

        assert await scene.block(now=self._after(resolved)) is True

        assert scene.latch['latched'] is True

    async def test_a_trip_record_that_cannot_be_read_keeps_the_latch(self, scene: CapScene):
        trip_id = await self._trip(scene)
        resolved = scene.queue.resolve(trip_id, 'let it look again', resolved_by='interactive')
        released = self._after(resolved)

        with patch.object(scene.queue, 'get', side_effect=OSError('disk error')):
            assert await scene.block(now=released) is True

        assert scene.latch['latched'] is True
        assert [record.id for record in scene.filed()] == [trip_id]

        assert await scene.block(now=released) is False

    async def test_without_a_queue_to_read_the_trip_record_the_latch_holds(self, scene: CapScene):
        trip_id = await self._trip(scene)
        resolved = scene.queue.resolve(trip_id, 'let it look again', resolved_by='interactive')

        assert await scene.block(now=self._after(resolved), escalation_queue=None) is True

        assert scene.latch['latched'] is True
