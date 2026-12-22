"""Tests for Harness._run_stale_l0_surface_pass: the mid-run stale-L0 surfacing (task 5543)."""

from __future__ import annotations

import asyncio
from datetime import UTC, datetime
from pathlib import Path
from unittest.mock import MagicMock

import pytest
from _l0_sweep_harness import l0_sweep_harness, pending_l0
from _recording_event_store import _RecordingEventStore
from escalation.models import Escalation

from orchestrator.harness import Harness
from orchestrator.stale_l0_strand_identity import STALE_L0_SURFACE_SENTINEL
from orchestrator.stale_l0_strands import StaleL0SurfaceSweep


@pytest.fixture
def harness(tmp_path: Path, mock_orch_config) -> Harness:
    mock_orch_config.orphan_l0_timeout_secs = 600.0
    mock_orch_config.stale_l0_surface_threshold_secs = 3600.0
    h = l0_sweep_harness(mock_orch_config, tmp_path / 'escalations')
    h.event_store = _RecordingEventStore()
    return h


def _submit_aged(harness: Harness, task_id: str, seconds_ago: float) -> Escalation:
    queue = harness._escalation_queue
    assert queue is not None
    esc = pending_l0(
        queue.make_id(task_id), task_id=task_id, pending_secs=seconds_ago, now=datetime.now(UTC),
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
    assert [e.id for e in queue.get_pending() if e.level == 0] == [esc.id]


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

    async def test_an_attended_strand_files_one_surface_l1_and_leaves_the_l0_alone(
        self, harness: Harness,
    ) -> None:
        harness._run_id = 'run-xyz'
        esc = _submit_aged(harness, '5189', 7200)
        harness._escalation_events['5189'] = asyncio.Event()
        sweep = StaleL0SurfaceSweep()

        await harness._run_stale_l0_surface_pass(sweep)
        await harness._run_stale_l0_surface_pass(sweep)

        queue = harness._escalation_queue
        assert queue is not None
        (record,) = [
            e for e in queue.get_pending()
            if e.level == 1 and e.task_id == STALE_L0_SURFACE_SENTINEL
        ]
        assert record.filing_claimant_run_id is not None
        assert record.filing_claimant_run_id == harness._filing_claimant_run_id
        assert 'attended=True' in record.detail
        assert esc.id in record.detail
        _assert_still_pending_l0(harness, esc)
