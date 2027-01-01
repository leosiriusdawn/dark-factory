"""The harness arms the merge lane's parked-member re-drive with its live delivered_checks config (task 4497).

A missing keyword would leave the re-drive unwired without an error, because a
lane built without the config never consults a member's declared checks.  Like
``test_harness_carrier_landing_wiring.py``, this starts a harness's
'merge-worker' service over a worker double, so only the worker's construction
is seen.
"""

from __future__ import annotations

from pathlib import Path
from unittest.mock import MagicMock

import pytest
from _parked_task_store import ParkedScheduler
from _startup_harness import merge_lane_harness_factory

from orchestrator.background_service import ManagedService

pytestmark = [pytest.mark.asyncio, pytest.mark.medium]


async def test_the_merge_worker_gets_the_harness_live_delivered_checks_config(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Identity, not equality: a config reload writes the live sub-model's leaves in place."""
    harness = merge_lane_harness_factory(tmp_path)()
    worker_cls = MagicMock()
    monkeypatch.setattr('orchestrator.harness.SpeculativeMergeWorker', worker_cls)
    [service] = [s for s in harness.lifecycle_services() if s.name == 'merge-worker']
    assert isinstance(service, ManagedService)
    monkeypatch.setattr(harness, 'scheduler', ParkedScheduler())

    await service.start()

    kwargs = worker_cls.call_args.kwargs
    assert 'delivered_checks' in kwargs, sorted(kwargs)
    assert kwargs['delivered_checks'] is harness.config.delivered_checks
