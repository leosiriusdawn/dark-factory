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
from unittest.mock import MagicMock

import pytest
import pytest_asyncio
from _workflow_helpers import FakeMetadataBackend
from escalation.models import Escalation
from escalation.queue import EscalationQueue
from shared.cost_store import CostStore

from orchestrator import b3_gate, unblock_auto_cap
from orchestrator.config import UnblockAutoConfig
from orchestrator.event_store import EventStore, EventType
from orchestrator.unblock_auto_cap import CAP_LATCH_KEY, refuse_over_cap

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
            **overrides,
        }
        return await refuse_over_cap(
            task_id=TASK,
            project_id='p',
            worktree=self.worktree,
            metadata=self.backend.blob,
            block_reason=BLOCK_REASON,
            cfg=UnblockAutoConfig(),
            now=now,
            **collaborators,
        )

    @property
    def latch(self) -> dict[str, Any]:
        return self.backend.blob[CAP_LATCH_KEY]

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


def test_the_latch_key_is_in_the_ad_hoc_metadata_namespace():
    assert CAP_LATCH_KEY == 'x_unblock_auto_cap'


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

        latch = scene.latch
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
        assert [refusal['data']['tripped'] for refusal in scene.refusals()] == [True, False]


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
