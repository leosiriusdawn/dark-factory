"""The harness's merge-halt operator surface reports the restart drain's admission halt (task 6451).

``Harness.get_merge_halt_status`` and ``Harness.force_unhalt_merge_queue`` are
driven end to end: a drain request in the fleet dir is read by the production
heartbeat pass (``Harness._write_merge_heartbeat``), whose drain participant
halts a real merge worker's admission and names the sweep as the halt's
holder, and the operator surface reads that halt back. The fleet dir and the
unit's identity are set through the environment exactly as systemd sets them.

This file imports no ``orchestrator.merge_lane`` or ``orchestrator.git_ops``
module: it reads harness privates, which the merge-lane ratchet
(``scripts/merge_lane_metrics.py``) would count against any lane-importing file.
"""

from __future__ import annotations

import os
import time
from pathlib import Path
from unittest.mock import MagicMock

import pytest
import pytest_asyncio
from _fleet_drain_fixtures import INVOCATION, request_drain, withdraw_drain
from _fleet_drain_fixtures import fleet_dir as fleet_dir
from _startup_harness import harness_with_real_merge_worker, merge_lane_harness_factory
from escalation.models import Escalation

from orchestrator.harness import Harness

pytestmark = [pytest.mark.asyncio, pytest.mark.medium]


@pytest_asyncio.fixture
async def harness(tmp_path: Path, fleet_dir: Path) -> Harness:
    """A Harness holding a real merge worker, built after *fleet_dir* set the unit's environment."""
    return await harness_with_real_merge_worker(merge_lane_harness_factory(tmp_path), MagicMock())


async def _heartbeat(h: Harness) -> None:
    """One production merge-heartbeat pass, which steers admission from the drain request."""
    await h._write_merge_heartbeat()


async def test_an_unhalted_queue_reports_neither_halt(harness: Harness) -> None:
    assert harness.get_merge_halt_status() == {
        'wired': True, 'halted': False, 'lane_halted': False,
        'owner_esc_id': None, 'admission_halt': None,
        'lane_halt_kind': None, 'operator_halt': None,
    }


async def test_an_operator_halt_reads_as_the_operator_kind_with_its_record(
    harness: Harness,
) -> None:
    t0 = time.time()
    harness.halt_merge_queue('stop: csv outage; UNHALT when X')

    status = harness.get_merge_halt_status()
    assert (status['lane_halt_kind'], status['owner_esc_id']) == ('operator', None)
    record = status['operator_halt']
    assert record is not None
    assert record['reason'] == 'stop: csv outage; UNHALT when X'
    assert record['holder'] == 'halt_merge_queue'
    assert t0 <= record['since_ts'] <= time.time()


async def test_an_ownerless_lane_halt_reads_as_the_unowned_kind(harness: Harness) -> None:
    worker = harness._merge_worker
    assert worker is not None
    worker.halt_for_wip('x')

    status = harness.get_merge_halt_status()
    assert (status['lane_halt_kind'], status['operator_halt']) == ('unowned', None)


async def test_the_snapshot_reports_the_same_kind_and_record_as_the_status(
    harness: Harness,
) -> None:
    # The auto-watcher reads the halt through get_merge_queue (the worker
    # snapshot), not get_merge_halt_status, so the two must agree.
    worker = harness._merge_worker
    assert worker is not None
    harness.halt_merge_queue('stop: csv outage; UNHALT when X')

    status = harness.get_merge_halt_status()
    snapshot = worker.snapshot()
    assert snapshot['lane_halt_kind'] == status['lane_halt_kind'] == 'operator'
    assert snapshot['operator_halt'] == status['operator_halt']


async def test_a_drain_halt_reads_as_halted_and_names_its_holder(
    harness: Harness, fleet_dir: Path,
) -> None:
    requested_ts = request_drain(fleet_dir)
    await _heartbeat(harness)

    status = harness.get_merge_halt_status()
    assert (status['halted'], status['lane_halted'], status['owner_esc_id']) == (True, False, None)
    admission = status['admission_halt']
    assert admission['reason'] == f'fleet restart drain requested_ts={requested_ts}'
    assert str(os.getpid()) in admission['holder']
    assert INVOCATION in admission['holder']
    assert requested_ts <= admission['since_ts'] <= time.time()

    await _heartbeat(harness)
    assert harness.get_merge_halt_status()['admission_halt'] == admission


async def test_unhalt_names_the_admission_halt_and_leaves_it_in_force(
    harness: Harness, fleet_dir: Path,
) -> None:
    request_drain(fleet_dir)
    await _heartbeat(harness)
    admission = harness.get_merge_halt_status()['admission_halt']

    answer = harness.force_unhalt_merge_queue('operator')

    assert answer['unhalted'] is False
    assert answer['admission_halt'] == admission
    assert answer['reason'] != 'queue not halted'
    assert admission['holder'] in answer['reason']
    after = harness.get_merge_halt_status()
    assert (after['halted'], after['admission_halt']) == (True, admission)


async def test_unhalt_names_an_admission_halt_with_no_holder_as_unattributed(
    harness: Harness,
) -> None:
    worker = harness._merge_worker
    assert worker is not None
    worker.halt_admission('admission halted with no holder named')

    answer = harness.force_unhalt_merge_queue('operator')

    assert answer['unhalted'] is False
    assert answer['admission_halt']['holder'] is None
    assert 'an unattributed holder' in answer['reason']
    assert 'admission halted with no holder named' in answer['reason']


async def test_the_active_owner_refusal_still_reports_the_admission_halt(
    harness: Harness, fleet_dir: Path,
) -> None:
    queue = harness._escalation_queue
    worker = harness._merge_worker
    assert queue is not None and worker is not None
    owner = Escalation(
        id=queue.make_id('4242'), task_id='4242', agent_role='orchestrator',
        severity='blocking', category='wip_conflict', summary='lane halt owner', level=1,
    )
    queue.submit(owner)
    worker.halt_for_wip('wip conflict')
    worker.set_halt_owner(owner.id)
    assert harness.get_merge_halt_status()['lane_halt_kind'] == 'escalation'
    request_drain(fleet_dir)
    await _heartbeat(harness)
    admission = harness.get_merge_halt_status()['admission_halt']
    assert admission is not None

    answer = harness.force_unhalt_merge_queue('operator')

    assert (answer['unhalted'], answer['owner_esc_id']) == (False, owner.id)
    assert answer['admission_halt'] == admission
    after = harness.get_merge_halt_status()
    assert (after['lane_halted'], after['owner_esc_id']) == (True, owner.id)


async def test_unhalt_lifts_an_ownerless_lane_halt_and_reports_the_admission_halt_still_holding(
    harness: Harness, fleet_dir: Path,
) -> None:
    harness.halt_merge_queue('operator halt')
    request_drain(fleet_dir)
    await _heartbeat(harness)
    before = harness.get_merge_halt_status()
    assert (before['lane_halted'], before['halted']) == (True, True)
    assert before['admission_halt'] is not None

    answer = harness.force_unhalt_merge_queue('operator')

    assert (answer['unhalted'], answer['prior_owner']) == (True, None)
    assert answer['admission_halt'] == before['admission_halt']
    after = harness.get_merge_halt_status()
    assert (after['lane_halted'], after['halted']) == (False, True)
    assert after['admission_halt'] == before['admission_halt']


async def test_withdrawing_the_drain_request_clears_the_reported_halt(
    harness: Harness, fleet_dir: Path,
) -> None:
    request_drain(fleet_dir)
    await _heartbeat(harness)
    assert harness.get_merge_halt_status()['halted'] is True

    withdraw_drain(fleet_dir)
    await _heartbeat(harness)

    status = harness.get_merge_halt_status()
    assert (status['halted'], status['admission_halt']) == (False, None)
