"""The harness hands its merge lane a carrier-landing closer over its own scheduler (task 13019).

Built like ``test_harness_shadow_merge_sink.py``: a harness over a seeded repo
from ``_startup_harness.py::merge_lane_harness_factory`` starts its
'merge-worker' lifecycle service with the worker class replaced where
``Harness._start_merge_worker`` imports it, so only the worker's construction
is seen. The harness's scheduler is the parked-member scheduler fake from
``_parked_task_store.py``.
"""

from __future__ import annotations

import asyncio
from pathlib import Path
from typing import Any
from unittest.mock import MagicMock

import pytest
from _orch_helpers import wait_responsive
from _parked_task_store import ParkedScheduler
from _scene_git import git
from _startup_harness import merge_lane_harness_factory

from orchestrator.background_service import ManagedService
from orchestrator.carrier_landing import CarrierLandingCloser
from orchestrator.harness import Harness
from orchestrator.merge_lane import UnawaitedLanding, UnawaitedLandingKind, UnawaitedLandingSink

pytestmark = [pytest.mark.asyncio, pytest.mark.medium]

#: How long the scheduled settle may take to write the done.
SETTLE_TIMEOUT = 30.0


class DoneSignallingScheduler(ParkedScheduler):
    """ParkedScheduler that sets ``done`` once ``mark_done`` has written."""

    def __init__(self) -> None:
        super().__init__()
        self.done = asyncio.Event()

    async def mark_done(self, task_id: str, *, kind: str, sha: str, note: str | None = None) -> None:
        await super().mark_done(task_id, kind=kind, sha=sha, note=note)
        self.done.set()


async def _sink_handed_to_the_lane(
    harness: Harness, sched: ParkedScheduler, monkeypatch: pytest.MonkeyPatch,
) -> UnawaitedLandingSink:
    """Start *harness*'s 'merge-worker' over *sched* and a worker double; the sink it was given.

    The services are built over the factory's scheduler double, which has
    every attribute their construction reads; the merge worker's start reads
    the scheduler afresh, so it gets *sched*.
    """
    worker_cls = MagicMock()
    monkeypatch.setattr('orchestrator.harness.SpeculativeMergeWorker', worker_cls)
    [service] = [s for s in harness.lifecycle_services() if s.name == 'merge-worker']
    assert isinstance(service, ManagedService)
    monkeypatch.setattr(harness, 'scheduler', sched)
    await service.start()
    kwargs: dict[str, Any] = dict(worker_cls.call_args.kwargs)
    assert 'unawaited_landing_sink' in kwargs, sorted(kwargs)
    return kwargs['unawaited_landing_sink']


async def test_a_landing_told_to_the_lanes_sink_marks_the_parked_carrier_merged(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    harness = merge_lane_harness_factory(tmp_path)()
    sched = DoneSignallingScheduler()
    merge_sha = git(Path(harness.git_ops.project_root), 'rev-parse', 'main')
    sink = await _sink_handed_to_the_lane(harness, sched, monkeypatch)
    await sched.park('7101')

    sink.note_unawaited_landing(UnawaitedLanding(
        task_id='7101', request_id='mr-7101', branch='task/7101',
        kind=UnawaitedLandingKind.LANDED, merge_sha=merge_sha,
    ))
    await wait_responsive(sched.done.wait(), timeout=SETTLE_TIMEOUT, label='7101 carrier done')

    assert sched.statuses['7101'] == ['merge-deferred', 'done']
    provenance = sched.provenance['7101']
    assert (provenance['kind'], provenance['commit']) == ('merged', merge_sha)


@pytest.mark.defect('review:13019:f237ce4da030')
async def test_the_closer_reads_the_harness_live_delivered_checks_config(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    # config.py::apply_reload writes a sub-model's leaves in place, keeping its
    # identity (config.py::_set_leaf, I3), so holding the live sub-model is
    # what lets a hot reload of delivered_checks reach the closer.
    harness = merge_lane_harness_factory(tmp_path)()

    sink = await _sink_handed_to_the_lane(harness, ParkedScheduler(), monkeypatch)

    assert isinstance(sink, CarrierLandingCloser)
    assert sink.delivered_checks is harness.config.delivered_checks


async def test_the_closer_counts_its_git_errors_against_the_harness_live_storm_thresholds(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    # The closer hands this sub-model to landing_evidence.py::branch_work_landed,
    # whose git_error storm escape reads its thresholds; holding the live one
    # lets a hot reload of recovery_emission reach it.
    harness = merge_lane_harness_factory(tmp_path)()

    sink = await _sink_handed_to_the_lane(harness, ParkedScheduler(), monkeypatch)

    assert isinstance(sink, CarrierLandingCloser)
    assert sink.recovery_emission is harness.config.recovery_emission
