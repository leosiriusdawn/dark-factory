"""Every BackgroundService the harness registers reports its failure streak to
the harness's one BackgroundServiceAlarm (task 15100), so a dead sweep files
an L1 instead of going silent after its last logged failure.
"""

from __future__ import annotations

import asyncio
import dataclasses
from pathlib import Path

import pytest
from escalation.categories import EscalationCategory
from escalation.queue import EscalationQueue
from shared.testing_virtual_clock import virtual_clock_test

from orchestrator.background_service import BackgroundService, BackoffPolicy
from orchestrator.background_service_alarm import BackgroundServiceAlarm, failing_sentinel
from orchestrator.config import OrchestratorConfig
from orchestrator.harness import Harness

pytestmark = pytest.mark.medium

_SCENARIO_BOUND_SECS = 60.0

_EXPECTED_AMONG = {
    'orphan-l0-reaper',
    'stranded-reconcile',
    'rejoin-wait',
    'terminal-status-watcher',
    'no-landings-breaker',
    'known-red-tick',
    'known-red-search',
    'merge-heartbeat',
    'task-meta-gc',
    'progress-age',
    'idle-workflow-reaper',
    'merge-test-schedule-fit',
    'ptodo-liveness-sweep',
}


def _registered_background_services(tmp_path: Path) -> tuple[Harness, list[BackgroundService]]:
    """A harness with every enable gate on, and every BackgroundService it registers."""
    config = OrchestratorConfig(project_root=tmp_path)
    config.ptodo_liveness_sweep_enabled = True
    harness = Harness(config)
    services = [s for s in harness.lifecycle_services() if isinstance(s, BackgroundService)]
    return harness, services


@pytest.mark.usefixtures('code_default_config')
class TestEveryBackgroundServiceReportsItsStreak:
    def test_every_registered_background_service_shares_the_harness_alarm(self, tmp_path: Path) -> None:
        _, services = _registered_background_services(tmp_path)

        assert {s.name for s in services} >= _EXPECTED_AMONG
        unwired = [s.name for s in services if not isinstance(s.streak_port, BackgroundServiceAlarm)]
        assert unwired == []
        assert len({id(s.streak_port) for s in services}) == 1

    @virtual_clock_test
    async def test_a_failing_registered_sweep_files_an_l1_and_its_recovery_resolves_it(
        self, tmp_path: Path,
    ) -> None:
        harness, services = _registered_background_services(tmp_path)
        queue = EscalationQueue(tmp_path / 'escalations')
        harness._escalation_queue = queue
        [reaper] = [s for s in services if s.name == 'orphan-l0-reaper']
        streaked, proceed, recovered = asyncio.Event(), asyncio.Event(), asyncio.Event()
        failures = reaper.max_failure_logs + 2
        passes = 0

        async def scripted() -> None:
            nonlocal passes
            passes += 1
            if passes <= failures:
                raise RuntimeError('poison record')
            if passes == failures + 1:
                streaked.set()
                await proceed.wait()
                return
            recovered.set()
            await asyncio.Event().wait()

        async def streak_then_recovery() -> None:
            await streaked.wait()
            [l1] = queue.get_by_task(failing_sentinel('orphan-l0-reaper'), status='pending')
            assert l1.level == 1
            assert l1.category == EscalationCategory.BACKGROUND_SERVICE_FAILING

            proceed.set()
            await recovered.wait()
            assert queue.get_by_task(failing_sentinel('orphan-l0-reaper'), status='pending') == []
            resolved = queue.get(l1.id)
            assert resolved is not None
            assert resolved.status == 'resolved'

        svc = dataclasses.replace(reaper, pass_fn=scripted, interval_secs=1.0, backoff=BackoffPolicy(1.0))
        svc.start()
        try:
            await asyncio.wait_for(streak_then_recovery(), _SCENARIO_BOUND_SECS)
        finally:
            await svc.stop()
