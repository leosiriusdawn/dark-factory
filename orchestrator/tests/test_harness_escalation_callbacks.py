"""The harness's escalation callbacks arrive on the harness's own event loop.

``Harness._start_escalation_server`` registers ``_on_escalation`` and
``_on_escalation_resolved`` on the queue it builds.  Both set an
``asyncio.Event`` a workflow awaits, which is safe only on the loop's thread.
The escalation server's ``resolve_issue`` tool runs on a worker thread, so the
registration must ask the queue to deliver on the loop
(``escalation/src/escalation/callback_delivery.py``).

Hangs are left to the suite's per-test timeout: no wait here carries a
deadline of its own.
"""

from __future__ import annotations

import asyncio
import threading
from collections.abc import AsyncIterator
from datetime import UTC, datetime
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
import pytest_asyncio
from _orch_helpers import claimant_row, wire_scheduler_liveness_mock
from escalation.authority import COORDINATOR_IDENTITY
from escalation.models import Escalation, ResolutionEvent
from escalation.queue import EscalationQueue

from orchestrator.fm_retry import FM_NULL_SENTINEL_URL
from orchestrator.harness import Harness
from orchestrator.recut_ruling import ruling_on_record, ruling_patch


class _StopComposition(Exception):
    """Raised by the create_server stub once the queue's callbacks are registered."""


@pytest_asyncio.fixture
async def wired(
    tmp_path: Path, mock_orch_config,
) -> AsyncIterator[tuple[Harness, EscalationQueue]]:
    """A Harness whose escalation queue has its production callbacks registered."""
    mock_orch_config.fused_memory.url = FM_NULL_SENTINEL_URL
    with (
        patch('orchestrator.harness.McpLifecycle'),
        patch('orchestrator.harness.OverrideStore'),
        patch('orchestrator.harness.Scheduler'),
        patch('orchestrator.harness.BriefingAssembler'),
    ):
        harness = Harness(mock_orch_config)
    harness.scheduler = MagicMock()
    harness.scheduler.get_status = AsyncMock(return_value='blocked')
    harness.scheduler.set_task_status = AsyncMock()
    harness.scheduler.get_task = AsyncMock(return_value=claimant_row('blocked'))
    harness.scheduler.update_task = AsyncMock(return_value=True)
    wire_scheduler_liveness_mock(harness.scheduler)

    captured: list[EscalationQueue] = []

    def stop_at_create_server(queue: EscalationQueue, *_args, **_kwargs):
        captured.append(queue)
        raise _StopComposition

    # Startup is stopped on purpose right after callback registration: the
    # create_server stub raises before any uvicorn server starts, so only the
    # queue wiring under test runs.
    with (
        patch('orchestrator.harness.create_server', stop_at_create_server),
        pytest.raises(_StopComposition),
    ):
        await harness._start_escalation_server()

    [queue] = captured
    yield harness, queue
    await asyncio.gather(*harness._background_tasks, return_exceptions=True)


def _l0(queue: EscalationQueue, task_id: str = 'T') -> Escalation:
    return Escalation(
        id=queue.make_id(task_id),
        task_id=task_id,
        agent_role='implementer',
        severity='blocking',
        category='design_concern',
        summary='harness callback delivery',
        level=0,
    )


def _in_thread(fn) -> None:
    """Run *fn* on a worker thread and block the calling (loop) thread until it ends."""
    errors: list[BaseException] = []

    def target() -> None:
        try:
            fn()
        except BaseException as e:  # surfaced on the calling thread below
            errors.append(e)

    worker = threading.Thread(target=target)
    worker.start()
    worker.join()
    if errors:
        raise errors[0]


@pytest.mark.asyncio
async def test_off_loop_resolve_wakes_the_workflow_on_the_loop(wired):
    harness, queue = wired
    esc = _l0(queue)
    queue.submit(esc)
    event = asyncio.Event()
    harness._escalation_events['T'] = event

    _in_thread(lambda: queue.resolve(esc.id, 'done'))

    assert not event.is_set(), 'the resolve callback ran on the worker thread'
    await event.wait()


@pytest.mark.asyncio
async def test_off_loop_submit_wakes_the_workflow_on_the_loop(wired):
    harness, queue = wired
    event = asyncio.Event()
    harness._escalation_events['T'] = event

    _in_thread(lambda: queue.submit(_l0(queue)))

    assert not event.is_set(), 'the notify callback ran on the worker thread'
    await event.wait()


@pytest.mark.asyncio
async def test_on_loop_resolve_wakes_the_workflow_before_returning(wired):
    harness, queue = wired
    esc = _l0(queue)
    queue.submit(esc)
    event = asyncio.Event()
    harness._escalation_events['T'] = event

    queue.resolve(esc.id, 'done')

    assert event.is_set()


async def _drain(harness: Harness) -> None:
    while harness._background_tasks:
        await asyncio.gather(*list(harness._background_tasks))


def _cluster(queue: EscalationQueue) -> tuple[Escalation, list[Escalation]]:
    members = []
    for task_id in ('M1', 'M2'):
        member = _l0(queue, task_id)
        member.level = 1
        queue.submit(member)
        members.append(member)
    l2 = _l0(queue, 'L2')
    l2.level = 2
    l2.members = [m.id for m in members]
    queue.submit(l2)
    return l2, members


def _never_reads(queue: EscalationQueue, monkeypatch: pytest.MonkeyPatch) -> list[str]:
    """Make ``queue.get`` raise, recording each id the harness tried to read."""
    reads: list[str] = []

    def raiser(esc_id: str, *_args, **_kwargs):
        reads.append(esc_id)
        raise AssertionError(f'the harness read {esc_id} back from the queue')

    monkeypatch.setattr(queue, 'get', raiser)
    return reads


class TestTheHarnessActsOnTheEventAlone:
    """Boundary row 11: a cascade member is torn down from its event, never a parent read."""

    @pytest.mark.asyncio
    async def test_members_of_a_parked_l2_are_blocked(self, wired, monkeypatch):
        harness, queue = wired
        l2, members = _cluster(queue)
        reads = _never_reads(queue, monkeypatch)

        queue.park(l2.id, 'held for a human', resolved_by=COORDINATOR_IDENTITY)
        await _drain(harness)

        for member in members:
            harness.scheduler.set_task_status.assert_any_await(member.task_id, 'blocked')
        assert reads == []

    @pytest.mark.asyncio
    async def test_members_of_a_restart_recut_l2_are_recut_from_the_event(
        self, wired, monkeypatch,
    ):
        harness, queue = wired
        l2, members = _cluster(queue)
        reads = _never_reads(queue, monkeypatch)
        ruled: list[ResolutionEvent] = []
        delivered = harness._on_escalation_resolved

        def spy(event: ResolutionEvent) -> None:
            ruled.append(event)
            delivered(event)

        queue.set_resolve_callback(spy, deliver_on=asyncio.get_running_loop())

        stored_l2 = queue.resolve(
            l2.id, 'cluster ruled: re-cut', resolved_by=COORDINATOR_IDENTITY,
            resolution_class='actionable', resolution_action='restart', recut=True,
        )
        await _drain(harness)

        assert stored_l2 is not None and stored_l2.resolved_at is not None
        patch = ruling_patch(
            ruling_on_record(stored_l2.id, stored_l2.resolved_at, now=datetime.now(UTC)),
        )
        for member in members:
            harness.scheduler.update_task.assert_any_await(member.task_id, patch)
            harness.scheduler.set_task_status.assert_any_await(member.task_id, 'pending')
        assert [e.ruling_record_id for e in ruled[1:]] == [l2.id, l2.id]
        assert reads == []
