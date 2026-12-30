"""The watcher supervisor defers a rotation that would only re-handle the outage (task 3327).

PRD plans/server-side-api-error-handling-prd.md C4: while the provider is
degraded, a watcher rotation whose every actionable L1 is API-attributed only
burns invocations against the degraded provider.  The rule is
``orchestrator/src/orchestrator/api_health_policy.py::ApiHealthPolicy.defers_watcher_rotation``;
these tests pin the harness side: the supervisor reads it through the policy
``Harness.__init__`` builds from ``config.api_health``, defers as a pure
pre-boot bypass, launches again when the gate closes or a non-API L1 arrives,
and fails OPEN on a queue read error, like ``_watcher_has_actionable_l1``.

The trip itself files the outage's ``api_degraded`` L1 (task 3328), which is
API-attributed, so it alone keeps the rotation deferred.
"""

from __future__ import annotations

import asyncio
import logging
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from escalation.categories import EscalationCategory
from escalation.models import Escalation, Sentinel
from escalation.queue import EscalationQueue
from shared.api_health import Closed, Open
from shared.cli_result import AgentResult
from shared.invocation_outcome import OK, ServerError

from orchestrator.config import OrchestratorConfig
from orchestrator.harness import Harness, WatcherOutageCause
from orchestrator.requeue_cause import RequeueCause
from orchestrator.scheduler import Scheduler

pytestmark = pytest.mark.medium


def _make_harness(tmp_path: Path) -> tuple[Harness, EscalationQueue]:
    """A real Harness built through __init__, so it owns the policy config.api_health builds.

    McpLifecycle, Scheduler and BriefingAssembler are patched during
    construction so no servers start; an unticked real Scheduler then stands
    in, so the watcher-outage resolver reads a real pause state.
    """
    config = OrchestratorConfig(project_root=tmp_path)
    with (
        patch('orchestrator.harness.McpLifecycle'),
        patch('orchestrator.harness.Scheduler'),
        patch('orchestrator.harness.BriefingAssembler'),
    ):
        h = Harness(config)
    h.scheduler = Scheduler(config)
    queue = EscalationQueue(tmp_path / 'esc')
    h._escalation_queue = queue
    return h, queue


def _submit_l1(
    queue: EscalationQueue,
    task_id: str,
    *,
    category: str,
    requeue_cause: str | None = None,
) -> str:
    esc = Escalation(
        id=queue.make_id(task_id),
        task_id=task_id,
        agent_role='scheduler',
        severity='blocking',
        category=category,
        summary=f'sample {category} L1 for the api-outage watcher deferral',
        level=1,
        retry_cap_trip=(
            None if requeue_cause is None
            else {'requeue_cause': requeue_cause, 'cap': 3, 'requeue_count': 3}
        ),
    )
    queue.submit(esc)
    return esc.id


def _submit_api_l1(queue: EscalationQueue, task_id: str = '41') -> str:
    return _submit_l1(
        queue, task_id,
        category='retry_cap_exhausted',
        requeue_cause=RequeueCause.PROVIDER_SERVER_ERROR.value,
    )


async def _trip(h: Harness) -> None:
    """A storm across distinct tasks, reported through the harness's own policy."""
    config = h.config.api_health
    for i in range(config.min_failures):
        await h.api_health.report(
            ServerError(status=529),
            task_id=f't{i % config.min_distinct_tasks}',
            account='max-a',
            role='implementer',
        )
    assert isinstance(h.api_health.gate.state(), Open)


async def _close(h: Harness) -> None:
    for _ in range(2):
        await h.api_health.report(OK(), task_id='t9', account='max-a', role='implementer')
    assert isinstance(h.api_health.gate.state(), Closed)


async def _run_one_iteration(h: Harness) -> tuple[AsyncMock, list[float]]:
    """Drive the supervisor until it either launches a rotation or sleeps once.

    Both the rotation spy and the fake sleep raise CancelledError, so the loop
    stops at whichever comes first: a launch shows as one awaited rotation and
    no sleep, a deferral or skip as no rotation and one recorded sleep.
    """
    sleep_durations: list[float] = []
    rotation_spy = AsyncMock(side_effect=asyncio.CancelledError())

    async def fake_sleep(duration: float) -> None:
        sleep_durations.append(duration)
        raise asyncio.CancelledError()

    with (
        patch.object(h, '_run_watcher_rotation', rotation_spy),
        patch('orchestrator.harness.asyncio.sleep', fake_sleep),
        pytest.raises(asyncio.CancelledError),
    ):
        await h._watcher_supervisor_loop()
    return rotation_spy, sleep_durations


class TestWatcherRotationDeferredByApiOutage:
    @pytest.mark.asyncio
    async def test_degraded_gate_and_only_api_l1s_defers_the_rotation(
        self, tmp_path: Path, caplog: pytest.LogCaptureFixture,
    ) -> None:
        h, queue = _make_harness(tmp_path)
        _submit_api_l1(queue)
        await _trip(h)

        assert h._watcher_has_actionable_l1() is True, (
            'the API L1 is actionable: a skip must come from the deferral, not the empty-queue precheck'
        )
        assert h._watcher_rotation_deferred_by_api_outage(h._watcher_actionable_l1s()) is True

        with caplog.at_level(logging.INFO, logger='orchestrator.harness'):
            rotation_spy, sleep_durations = await _run_one_iteration(h)

        rotation_spy.assert_not_called()
        assert sleep_durations == [h.config.watcher_empty_queue_poll_secs]
        assert any('provider degraded' in r.getMessage() for r in caplog.records), [
            r.getMessage() for r in caplog.records
        ]

    @pytest.mark.asyncio
    async def test_a_deferral_offers_no_watcher_outage_recovery_evidence(
        self, tmp_path: Path,
    ) -> None:
        """A deferred rotation proves nothing about the watcher: its outage L2 stays open."""
        h, queue = _make_harness(tmp_path)
        _submit_api_l1(queue)
        h._file_watcher_outage_l2(WatcherOutageCause.GUARD_TRIP, 'watcher_crashloop')
        l2_id = queue.find_pending_l2_by_root_cause(h._WATCHER_OUTAGE_ROOT_CAUSE)
        assert l2_id is not None
        await _trip(h)

        rotation_spy, _sleeps = await _run_one_iteration(h)

        rotation_spy.assert_not_called()
        assert queue.find_pending_l2_by_root_cause(h._WATCHER_OUTAGE_ROOT_CAUSE) == l2_id

    @pytest.mark.asyncio
    async def test_a_non_api_l1_launches_the_rotation_on_a_degraded_gate(
        self, tmp_path: Path,
    ) -> None:
        h, queue = _make_harness(tmp_path)
        _submit_api_l1(queue)
        _submit_l1(queue, '77', category='design_concern')
        await _trip(h)

        assert h._watcher_rotation_deferred_by_api_outage(h._watcher_actionable_l1s()) is False
        rotation_spy, sleep_durations = await _run_one_iteration(h)

        assert rotation_spy.await_count == 1
        assert sleep_durations == []

    @pytest.mark.asyncio
    async def test_a_closed_gate_launches_the_rotation_for_api_only_l1s(
        self, tmp_path: Path,
    ) -> None:
        h, queue = _make_harness(tmp_path)
        _submit_api_l1(queue)
        await _trip(h)
        assert h._watcher_rotation_deferred_by_api_outage(h._watcher_actionable_l1s()) is True

        await _close(h)

        assert h._watcher_rotation_deferred_by_api_outage(h._watcher_actionable_l1s()) is False
        rotation_spy, sleep_durations = await _run_one_iteration(h)
        assert rotation_spy.await_count == 1
        assert sleep_durations == []

    @pytest.mark.asyncio
    async def test_a_queue_read_error_fails_open_and_launches(
        self, tmp_path: Path, caplog: pytest.LogCaptureFixture,
    ) -> None:
        h, queue = _make_harness(tmp_path)
        _submit_api_l1(queue)
        await _trip(h)

        with (
            patch.object(queue, 'get_pending', side_effect=RuntimeError('boom')),
            caplog.at_level(logging.WARNING, logger='orchestrator.harness'),
        ):
            assert h._watcher_actionable_l1s() is None
            assert h._watcher_rotation_deferred_by_api_outage(None) is False
            rotation_spy, sleep_durations = await _run_one_iteration(h)

        assert rotation_spy.await_count == 1
        assert sleep_durations == []
        assert any(r.levelno == logging.WARNING for r in caplog.records)

    @pytest.mark.asyncio
    async def test_a_raising_policy_fails_open_and_launches(
        self, tmp_path: Path, caplog: pytest.LogCaptureFixture,
    ) -> None:
        h, queue = _make_harness(tmp_path)
        _submit_api_l1(queue)
        await _trip(h)

        with (
            patch.object(
                h.api_health, 'defers_watcher_rotation', side_effect=RuntimeError('boom'),
            ),
            caplog.at_level(logging.WARNING, logger='orchestrator.harness'),
        ):
            assert h._watcher_rotation_deferred_by_api_outage(h._watcher_actionable_l1s()) is False
            assert any(r.levelno == logging.WARNING for r in caplog.records)
            rotation_spy, sleep_durations = await _run_one_iteration(h)

        assert rotation_spy.await_count == 1
        assert sleep_durations == []

    def test_a_missing_queue_fails_open(self, tmp_path: Path) -> None:
        h, _queue = _make_harness(tmp_path)
        h._escalation_queue = None
        assert h._watcher_actionable_l1s() is None
        assert h._watcher_rotation_deferred_by_api_outage(None) is False

    def test_the_harness_builds_its_gate_from_config_api_health(self, tmp_path: Path) -> None:
        h, _queue = _make_harness(tmp_path)
        gate = h.api_health.gate
        config = h.config.api_health
        assert (
            gate.window_secs, gate.min_failures, gate.min_distinct_tasks, gate.failure_rate_threshold,
        ) == (
            config.window_secs, config.min_failures, config.min_distinct_tasks,
            config.failure_rate_threshold,
        )


class TestTheOutagesOwnRecord:
    """The harness wires the api_degraded lifecycle to its policy's reports (task 3328)."""

    @pytest.mark.asyncio
    async def test_a_trip_files_one_api_degraded_l1_that_defers_the_rotation(self, tmp_path: Path) -> None:
        h, queue = _make_harness(tmp_path)

        await _trip(h)

        [l1] = queue.get_pending()
        assert (l1.task_id, l1.category, l1.level) == (
            Sentinel.API_DEGRADED, EscalationCategory.API_DEGRADED, 1,
        )
        rotation_spy, sleep_durations = await _run_one_iteration(h)
        rotation_spy.assert_not_called()
        assert sleep_durations == [h.config.watcher_empty_queue_poll_secs]

        await _close(h)

        assert queue.get_by_task(Sentinel.API_DEGRADED, status='pending') == []

    @pytest.mark.asyncio
    async def test_a_harness_with_no_queue_reports_a_storm_without_warnings(
        self, tmp_path: Path, caplog: pytest.LogCaptureFixture,
    ) -> None:
        """No queue means no lifecycle call at all, not a failed one that warns on every report."""
        h, _queue = _make_harness(tmp_path)
        h._escalation_queue = None

        with caplog.at_level(logging.WARNING):
            await _trip(h)

        assert h.api_health.gate.is_degraded
        lifecycle_loggers = {'orchestrator.api_degraded', 'orchestrator.api_health_policy'}
        assert [r.getMessage() for r in caplog.records if r.name in lifecycle_loggers] == []


class TestWatcherRotationReportsToTheGate:
    @pytest.mark.asyncio
    async def test_the_rotation_reports_through_the_harness_policy(self, tmp_path: Path) -> None:
        """Its task_id '' becomes None in the report, so a watcher failure never fakes breadth."""
        h, _queue = _make_harness(tmp_path)
        h.mcp = MagicMock()
        h.mcp.mcp_config_json.return_value = {'mcp': 'sentinel'}
        h._run_id = 'run-watcher-api-health'
        captured: dict[str, object] = {}

        async def fake_invoke(*_args: object, **kwargs: object) -> AgentResult:
            captured.update(kwargs)
            return AgentResult(success=True, output='')

        with patch('orchestrator.harness.invoke_with_cap_retry', fake_invoke):
            await h._run_watcher_rotation()

        assert captured['api_health'] is h.api_health
        assert captured['task_id'] == ''
