"""The harness builds its merge worker with the run's shadow coordinator as the finalized sink (task 5388).

Kept apart from test_harness_shadow_wiring.py because it is the only shadow
wiring row that touches the merge lane: the worker class is replaced where
``Harness._start_merge_worker`` imports it, so only its construction is seen.
"""

from __future__ import annotations

from typing import Any
from unittest.mock import MagicMock

import pytest
from _startup_harness import merge_lane_harness_factory

from orchestrator import harness as harness_mod
from orchestrator.background_service import ManagedService
from orchestrator.harness import Harness
from orchestrator.merge_lane.ports import NULL_FINALIZED_SINK
from orchestrator.shadow_eval import ShadowCoordinator

pytestmark = pytest.mark.medium


async def _worker_kwargs(
    harness: Harness, monkeypatch: pytest.MonkeyPatch, coordinator: Any,
) -> dict[str, Any]:
    """Start 'shadow-eval' building *coordinator*, then 'merge-worker'; the worker's kwargs."""
    monkeypatch.setattr(harness_mod, 'build_shadow_coordinator', lambda *a, **k: coordinator)
    worker_cls = MagicMock()
    monkeypatch.setattr('orchestrator.merge_lane.worker.SpeculativeMergeWorker', worker_cls)
    harness._build_lifecycle_registry()
    assert harness._lifecycle is not None

    for service in harness._lifecycle.services:
        if service.name in ('shadow-eval', 'merge-worker'):
            assert isinstance(service, ManagedService)
            await service.start()

    return dict(worker_cls.call_args.kwargs)


@pytest.mark.asyncio
class TestMergeWorkerSink:
    async def test_the_worker_settles_into_the_coordinator(self, tmp_path, monkeypatch):
        coordinator = MagicMock(spec=ShadowCoordinator)

        kwargs = await _worker_kwargs(merge_lane_harness_factory(tmp_path)(), monkeypatch, coordinator)

        assert kwargs['shadow_coordinator'] is coordinator

    async def test_without_a_coordinator_the_worker_gets_the_null_sink(self, tmp_path, monkeypatch):
        kwargs = await _worker_kwargs(merge_lane_harness_factory(tmp_path)(), monkeypatch, None)

        assert kwargs['shadow_coordinator'] is NULL_FINALIZED_SINK
