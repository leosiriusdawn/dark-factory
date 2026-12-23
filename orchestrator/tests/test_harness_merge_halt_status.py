"""The harness's merge-halt operator surface reports the restart drain's admission halt (task 6451).

``Harness.get_merge_halt_status`` and ``Harness.force_unhalt_merge_queue`` are
driven end to end: a drain request in the fleet dir is read by the production
heartbeat pass (``Harness._write_merge_heartbeat``), whose drain participant
halts a real merge worker's admission and names the sweep as the halt's
holder, and the operator surface reads that halt back. The fleet dir and the
unit's identity are set through the environment exactly as systemd sets them.

Its ``schedule`` entry (task 12427) reports the rotating merge test schedule:
the configured and effective mode, the cursor and newest fit id read from the
project's schedule store, and a summary of the newest merge_verify row's
``schedule`` block read from the harness's event store.

This file imports no ``orchestrator.merge_lane`` or ``orchestrator.git_ops``
module: it reads harness privates, which the merge-lane ratchet
(``scripts/merge_lane_metrics.py``) would count against any lane-importing file.
"""

from __future__ import annotations

import base64
import os
import time
from pathlib import Path
from typing import Any
from unittest.mock import MagicMock

import pytest
import pytest_asyncio
from _fleet_drain_fixtures import INVOCATION, request_drain, withdraw_drain
from _fleet_drain_fixtures import fleet_dir as fleet_dir
from _merge_test_schedule_fit import model_fit
from _startup_harness import harness_with_real_merge_worker, merge_lane_harness_factory
from escalation.models import Escalation
from shared.run_events import EventType

from orchestrator.config import OrchestratorConfig
from orchestrator.event_store import EventStore
from orchestrator.harness import Harness
from orchestrator.merge_test_schedule.model import Mode, RunReason
from orchestrator.merge_test_schedule.run_reason_code import (
    RUN_REASONS_FIELD,
    FileRunCode,
    encode_run_reasons,
)
from orchestrator.merge_test_schedule.state import (
    ScheduleStore,
    advance_cursor,
    schedule_db_path,
    write_model_fit,
)
from orchestrator.merge_test_schedule_config import MergeTestScheduleConfig

pytestmark = [pytest.mark.asyncio, pytest.mark.medium]


@pytest_asyncio.fixture
async def harness(tmp_path: Path, fleet_dir: Path) -> Harness:
    """A Harness holding a real merge worker, built after *fleet_dir* set the unit's environment."""
    return await harness_with_real_merge_worker(merge_lane_harness_factory(tmp_path), MagicMock())


async def _heartbeat(h: Harness) -> None:
    """One production merge-heartbeat pass, which steers admission from the drain request."""
    await h._write_merge_heartbeat()


async def test_an_unhalted_queue_reports_neither_halt(harness: Harness) -> None:
    status = harness.get_merge_halt_status()
    assert {key: value for key, value in status.items() if key not in {'schedule', 'known_red'}} == {
        'wired': True, 'halted': False, 'lane_halted': False,
        'owner_esc_id': None, 'admission_halt': None,
        'lane_halt_kind': None, 'operator_halt': None,
    }
    assert set(status) == {
        'wired', 'halted', 'lane_halted', 'owner_esc_id', 'admission_halt',
        'lane_halt_kind', 'operator_halt', 'schedule', 'known_red',
    }


# ── the known-red book's entry (task 12435) ───────────────────────────────


async def test_the_known_red_block_is_the_worker_books_and_empty_and_off(harness: Harness) -> None:
    known_red = harness.get_merge_halt_status()['known_red']

    assert (known_red['mode'], known_red['ok'], known_red['storm'], known_red['entries']) == ('off', True, False, [])
    # The cap is MAX_RUNNING_CONTROLS, pinned in test_known_red_arm.py: this file imports no merge_lane module.
    controls = known_red['controls']
    assert (sorted(controls), controls['running'], controls['skipped_at_cap']) == (
        ['cap', 'running', 'skipped_at_cap'], 0, 0,
    )
    assert controls['cap'] > 0
    assert harness._merge_worker is not None
    assert harness._merge_worker.snapshot()['known_red'] == known_red


async def test_a_harness_without_a_merge_worker_is_unwired(tmp_path: Path) -> None:
    assert Harness(OrchestratorConfig(project_root=tmp_path)).get_merge_halt_status() == {'wired': False}


# ── the rotating merge test schedule's entry (task 12427) ─────────────────

_SCHEDULE_KEYS = {'configured_mode', 'effective_mode', 'cursor', 'latest_fit_id', 'last_block'}


def _log_mode(harness: Harness, monkeypatch: pytest.MonkeyPatch) -> ScheduleStore:
    monkeypatch.setattr(harness.config, 'merge_test_schedule', MergeTestScheduleConfig(mode=Mode.LOG))
    return ScheduleStore(schedule_db_path(Path(harness.config.project_root)))


def _block(run_key: str, codes: list[FileRunCode], *, cursor: int, fit_id: int) -> dict[str, Any]:
    """A planned block over len(*codes*) files, the left-out ones in its MSB-first bitmap."""
    bitmap = bytearray((len(codes) + 7) // 8)
    for index, code in enumerate(codes):
        if code.reason is None:
            bitmap[index // 8] |= 0x80 >> (index % 8)
    return {
        'mode': 'log', 'status': 'planned', 'run_key': run_key, 'fit_id': fit_id, 'cursor': cursor,
        'enumeration_digest': 'digest', RUN_REASONS_FIELD: encode_run_reasons(codes),
        'excluded_bits': base64.b64encode(bytes(bitmap)).decode('ascii'),
        'by_reason': {'changed': {'files': 1, 'seconds': 2.0}},
    }


def _emit_merge_verify(harness: Harness, data: dict[str, Any]) -> None:
    """A merge_verify row in the harness's event store; this rig's harness opens none, so the first call opens one."""
    if harness.event_store is None:
        harness.event_store = EventStore(Path(harness.config.project_root).parent / 'runs.db', run_id='halt-status')
    harness.event_store.emit(EventType.merge_verify, task_id='t1', data={'passed': True, **data})


async def test_mode_off_reports_off_and_no_block(harness: Harness) -> None:
    schedule = harness.get_merge_halt_status()['schedule']

    assert set(schedule) == _SCHEDULE_KEYS
    assert (schedule['configured_mode'], schedule['effective_mode'], schedule['last_block']) == ('off', 'off', None)
    assert not schedule_db_path(Path(harness.config.project_root)).exists()


async def test_log_mode_reports_the_store_and_summarises_the_newest_block(
    harness: Harness, monkeypatch: pytest.MonkeyPatch,
) -> None:
    store = _log_mode(harness, monkeypatch)
    for _ in range(3):
        await advance_cursor(store)
    for fit_id in (1, 2):
        await write_model_fit(store, model_fit(fit_id=fit_id), {'file_runs': 0})
    left_out = FileRunCode(None)
    _emit_merge_verify(harness, {'schedule': _block('rk-old', [left_out], cursor=2, fit_id=1)})
    _emit_merge_verify(harness, {'schedule': _block(
        'rk-new',
        [FileRunCode(RunReason.CHANGED), left_out, left_out, FileRunCode(RunReason.NO_COVERAGE), left_out],
        cursor=3, fit_id=2,
    )})
    _emit_merge_verify(harness, {})  # a newer row with no block: a narrow gate, or a verify in mode off

    schedule = harness.get_merge_halt_status()['schedule']

    assert {key: schedule[key] for key in _SCHEDULE_KEYS - {'last_block'}} == {
        'configured_mode': 'log', 'effective_mode': 'log', 'cursor': 3, 'latest_fit_id': 2,
    }
    assert schedule['last_block'] == {
        'run_key': 'rk-new', 'status': 'planned', 'mode': 'log', 'fit_id': 2, 'cursor': 3,
        'files': 5, 'excluded': 3, 'reason': None,
    }


async def test_an_unavailable_block_is_summarised_with_its_reason(
    harness: Harness, monkeypatch: pytest.MonkeyPatch,
) -> None:
    _log_mode(harness, monkeypatch)
    _emit_merge_verify(harness, {'schedule': {
        'mode': 'log', 'status': 'unavailable', 'run_key': 'rk-u', 'reason': 'no_model_fit', 'detail': 'no fit',
    }})

    assert harness.get_merge_halt_status()['schedule']['last_block'] == {
        'run_key': 'rk-u', 'status': 'unavailable', 'mode': 'log', 'fit_id': None, 'cursor': None,
        'files': None, 'excluded': None, 'reason': 'no_model_fit',
    }


async def test_an_unreadable_store_reports_unknown_and_does_not_raise(
    harness: Harness, monkeypatch: pytest.MonkeyPatch,
) -> None:
    path = _log_mode(harness, monkeypatch).path
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(b'not a database at all, just bytes' * 10)

    status = harness.get_merge_halt_status()

    assert status['wired'] is True
    assert status['schedule']['effective_mode'] == 'unknown'
    assert status['schedule']['reason']


async def test_an_unwired_harness_reports_only_that(tmp_path: Path, fleet_dir: Path) -> None:
    assert merge_lane_harness_factory(tmp_path)().get_merge_halt_status() == {'wired': False}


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
