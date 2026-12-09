"""The harness owns one claimant lease: its place in the lifecycle, and the startup stamp of recovered merges (task 10941)."""

from __future__ import annotations

import asyncio
from dataclasses import dataclass
from pathlib import Path
from unittest.mock import AsyncMock

import pytest
from _orch_helpers import HermeticMcpSession, _init_harness_state_for_test
from escalation.pins import classify_pins

from orchestrator.claimant_lease import lease_claimant_run_id
from orchestrator.config import OrchestratorConfig
from orchestrator.harness import Harness
from orchestrator.merge_lane.types import InFlightMergeRegistry
from orchestrator.scheduler import Scheduler

TID = '591'


@dataclass(frozen=True)
class _Filed:
    id: str
    level: int
    severity: str
    filing_claimant_run_id: str | None


@pytest.fixture
def config(tmp_path: Path) -> OrchestratorConfig:
    return OrchestratorConfig(project_root=tmp_path)


def _make_harness(config: OrchestratorConfig, scheduler: Scheduler) -> Harness:
    harness = Harness.__new__(Harness)
    _init_harness_state_for_test(harness)
    harness.config = config
    harness.scheduler = scheduler
    harness._workflow_cancel_events = {}
    harness._merge_inflight_registry = InFlightMergeRegistry()
    harness._run_id = 'run-test'
    return harness


def test_the_lease_is_stopped_before_the_merge_worker(config: OrchestratorConfig) -> None:
    harness = Harness(config)

    harness._build_lifecycle_registry()

    assert harness._lifecycle is not None
    names = [service.name for service in harness._lifecycle.services]
    assert names[names.index('merge-worker') + 1] == 'claimant-lease'


@pytest.mark.asyncio
async def test_a_recovered_merge_request_is_stamped_with_the_lease_identity_at_startup(
    config: OrchestratorConfig, monkeypatch: pytest.MonkeyPatch,
) -> None:
    scheduler = Scheduler(config, mcp_session=HermeticMcpSession())
    writes = AsyncMock(return_value=True)
    monkeypatch.setattr(scheduler, 'get_status', AsyncMock(return_value='pending'))
    monkeypatch.setattr(scheduler, 'set_task_claimant', writes)
    harness = _make_harness(config, scheduler)
    request = asyncio.get_running_loop().create_future()
    assert harness._merge_inflight_registry.acquire(TID, TID, request, request_id='req-1', source='recovery')

    try:
        await harness._reconcile_claimant_lease_at_startup()
    finally:
        request.cancel()

    lease_identity = lease_claimant_run_id(harness._run_id)
    assert lease_identity is not None
    writes.assert_awaited_once()
    assert writes.await_args is not None
    assert writes.await_args.args == (TID,)
    assert writes.await_args.kwargs['claimant_run_id'] == lease_identity
    assert writes.await_args.kwargs['heartbeat_at']

    harness_identity = harness._filing_claimant_run_id
    assert lease_identity != harness_identity
    harness_l0 = _Filed(id='esc-591-1', level=0, severity='blocking', filing_claimant_run_id=harness_identity)
    report = classify_pins(TID, [harness_l0], live_claimant=True, live_claimant_id=lease_identity)
    assert report.dead_l0 == ('esc-591-1',)
