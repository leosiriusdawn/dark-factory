"""Tests for Harness._run_stale_l0_surface_pass: the mid-run stale-L0 surfacing (task 5543)."""

from __future__ import annotations

import asyncio
from datetime import UTC, datetime, timedelta
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from _curator_fake import FakeCurator
from _recording_event_store import _RecordingEventStore
from escalation.models import Escalation
from escalation.queue import EscalationQueue

from orchestrator.harness import Harness
from orchestrator.stale_l0_strands import StaleL0SurfaceSweep


@pytest.fixture
def harness(tmp_path: Path, mock_orch_config) -> Harness:
    """Real Harness with a real EscalationQueue on tmp_path; other internals mocked."""
    mock_orch_config.orphan_l0_reaper_enabled = True
    mock_orch_config.orphan_l0_timeout_secs = 600.0
    mock_orch_config.stale_l0_surface_threshold_secs = 3600.0
    mock_orch_config.info_l0_router_enabled = True
    mock_orch_config.info_l0_router_ticket_timeout_secs = 900.0
    mock_orch_config.info_l0_router_max_conversions_per_sweep = 20

    with (
        patch('orchestrator.harness.McpLifecycle'),
        patch('orchestrator.harness.Scheduler'),
        patch('orchestrator.harness.BriefingAssembler'),
    ):
        h = Harness(mock_orch_config)

    h.scheduler.is_actively_held = MagicMock(return_value=False)
    h.scheduler.get_task = AsyncMock(return_value={'status': 'in-progress', 'metadata': {}})
    h.scheduler.dispatch_tool = FakeCurator()
    h._escalation_queue = EscalationQueue(tmp_path / 'escalations')
    h.event_store = _RecordingEventStore()
    return h


def _submit_aged(harness: Harness, task_id: str, seconds_ago: float) -> Escalation:
    """A blocking L0 with no filing_claimant_run_id, so escalation.pins treats it as a queue handoff."""
    queue = harness._escalation_queue
    assert queue is not None
    esc = Escalation(
        id=queue.make_id(task_id),
        task_id=task_id,
        agent_role='implementer',
        severity='blocking',
        category='design_concern',
        summary=f'aged {seconds_ago}s',
        timestamp=(datetime.now(UTC) - timedelta(seconds=seconds_ago)).isoformat(),
        level=0,
    )
    queue.submit(esc)
    return esc


def _surfaced(harness: Harness) -> list[dict]:
    store = harness.event_store
    assert isinstance(store, _RecordingEventStore)
    return [payload for name, payload in store.events if name == 'stale_l0_strand_surfaced']


def _assert_still_pending_l0(harness: Harness, esc: Escalation) -> None:
    queue = harness._escalation_queue
    assert queue is not None
    record = queue.get(esc.id)
    assert record is not None
    assert (record.status, record.level) == ('pending', 0)
    assert [e.id for e in queue.get_pending()] == [esc.id]


@pytest.mark.asyncio
class TestStaleL0SurfacePass:
    async def test_a_parked_workflow_marks_the_strand_attended(self, harness: Harness) -> None:
        esc = _submit_aged(harness, '5189', 7200)
        harness._escalation_events['5189'] = asyncio.Event()

        await harness._run_stale_l0_surface_pass(StaleL0SurfaceSweep())

        [event] = _surfaced(harness)
        assert event['task_id'] == '5189'
        assert event['data']['escalation_id'] == esc.id
        assert event['data']['attended'] is True
        _assert_still_pending_l0(harness, esc)

    async def test_an_actively_held_task_marks_the_strand_attended(
        self, harness: Harness,
    ) -> None:
        _submit_aged(harness, '5189', 7200)
        harness.scheduler.is_actively_held = MagicMock(return_value=True)

        await harness._run_stale_l0_surface_pass(StaleL0SurfaceSweep())

        [event] = _surfaced(harness)
        assert event['data']['attended'] is True

    async def test_no_live_signal_marks_the_strand_unattended(self, harness: Harness) -> None:
        _submit_aged(harness, '5189', 7200)

        await harness._run_stale_l0_surface_pass(StaleL0SurfaceSweep())

        [event] = _surfaced(harness)
        assert event['data']['attended'] is False

    async def test_no_escalation_queue_is_a_no_op(self, harness: Harness) -> None:
        harness._escalation_queue = None

        await harness._run_stale_l0_surface_pass(StaleL0SurfaceSweep())

        assert _surfaced(harness) == []

    async def test_the_strand_the_reaper_defers_is_surfaced_and_left_alone(
        self, harness: Harness,
    ) -> None:
        esc = _submit_aged(harness, '5189', 7200)
        harness._escalation_events['5189'] = asyncio.Event()

        assert await harness._reap_orphan_l0_escalations() == 0
        _assert_still_pending_l0(harness, esc)

        await harness._run_stale_l0_surface_pass(StaleL0SurfaceSweep())

        [event] = _surfaced(harness)
        assert event['data']['escalation_id'] == esc.id
        assert event['data']['attended'] is True
        _assert_still_pending_l0(harness, esc)

    async def test_a_young_attended_l0_is_not_surfaced(self, harness: Harness) -> None:
        _submit_aged(harness, '5189', 120)
        harness._escalation_events['5189'] = asyncio.Event()

        await harness._run_stale_l0_surface_pass(StaleL0SurfaceSweep())

        assert _surfaced(harness) == []
