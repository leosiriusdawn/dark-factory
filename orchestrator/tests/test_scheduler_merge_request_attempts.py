"""A merge request seals, reopens and ends its task's attempt (plans/start-on-queued-work-prd.md section 5.2).

Driven at the Scheduler boundary: ``merge_request_opened`` and
``merge_request_closed`` are what the harness's merge-request registry reports,
and the attempt register shows what each did.
"""

from __future__ import annotations

from datetime import UTC, datetime

import pytest
from _queued_work_rig import build_rig, dispatch, pending
from _scheduler_owner import Schedulers
from _scheduler_owner import schedulers as schedulers

from orchestrator.attempt_register import AttemptOrigin, AttemptState
from orchestrator.pin_reservation import Blocker, BlockerKind
from orchestrator.restored_hold import RestoredHoldKind

pytestmark = [pytest.mark.usefixtures('code_default_config'), pytest.mark.asyncio, pytest.mark.medium]

SINCE = datetime(2026, 12, 4, 0, 0, 0, tzinfo=UTC)
SWITCH = pytest.mark.parametrize('switch', [True, False], ids=['switch-on', 'switch-off'])


def _state(rig, task_id: str) -> AttemptState | None:
    attempt = rig.scheduler.attempts.current(task_id)
    return None if attempt is None else rig.scheduler.attempts.state(attempt)


def _restore_recovered_request(rig, task_id: str, *keys: str) -> None:
    result = rig.scheduler.restore_hold(
        task_id, list(keys), reason='recovered merge request', kind=RestoredHoldKind.RECOVERED_REQUEST,
        attempt_origin=AttemptOrigin.RECOVERED_REQUEST,
    )
    assert result.acquired


@SWITCH
async def test_a_dispatched_task_is_sealed_by_its_request_and_works_again_when_it_is_answered(
    schedulers: Schedulers,
    tmp_path, monkeypatch, switch,
):
    rig = build_rig(schedulers, tmp_path, monkeypatch, switch=switch)
    await dispatch(rig, pending('S', 's.py'))
    attempts = rig.scheduler.attempts
    attempt = attempts.current('S')
    assert attempt is not None and attempts.state(attempt) is AttemptState.WORKING

    rig.scheduler.merge_request_opened('S')
    assert attempts.state(attempt) is AttemptState.SEALED

    rig.scheduler.merge_request_closed('S')
    assert attempts.state(attempt) is AttemptState.WORKING
    assert attempts.current('S') == attempt

    before = attempts.moment
    rig.scheduler.merge_request_opened('S')
    assert attempts.state(attempt) is AttemptState.SEALED
    assert attempts.resubmitted_since(attempt, before)


@SWITCH
async def test_a_recovered_request_hold_is_sealed_at_restore_and_ended_when_answered(
    schedulers: Schedulers,
    tmp_path, monkeypatch, switch,
):
    rig = build_rig(schedulers, tmp_path, monkeypatch, switch=switch)
    _restore_recovered_request(rig, 'S', 'f.py')
    attempts = rig.scheduler.attempts
    attempt = attempts.current('S')
    assert attempt is not None and attempts.state(attempt) is AttemptState.SEALED

    rig.scheduler.merge_request_opened('S')
    assert attempts.state(attempt) is AttemptState.SEALED

    rig.scheduler.merge_request_closed('S')
    assert attempts.current('S') is None
    assert attempts.state(attempt) is AttemptState.ENDED


async def test_a_hold_waiting_for_a_start_is_a_working_attempt(schedulers: Schedulers, tmp_path, monkeypatch):
    rig = build_rig(schedulers, tmp_path, monkeypatch)

    result = rig.scheduler.restore_hold(
        'S', ['f.py'], reason='rejoin stamp', kind=RestoredHoldKind.WAITING_FOR_START, attempt_origin=AttemptOrigin.REJOIN_STAMP,
        waiting_since=SINCE,
    )

    assert result.acquired
    attempt = rig.scheduler.attempts.current('S')
    assert attempt is not None
    assert rig.scheduler.attempts.state(attempt) is AttemptState.WORKING


async def test_a_recovered_hold_handed_to_a_stamp_holds_its_keys_as_a_writer(schedulers: Schedulers, tmp_path, monkeypatch):
    rig = build_rig(schedulers, tmp_path, monkeypatch)
    _restore_recovered_request(rig, 'S', 'f.py')

    rig.scheduler.merge_request_closed('S')
    assert rig.scheduler.mark_restored_hold_waiting('S', SINCE)

    assert _state(rig, 'S') is AttemptState.WORKING
    assert rig.scheduler.lock_table.is_held('S')
    assert rig.scheduler.lock_table.blockers('N', ['f.py']) == [Blocker('f.py', 'S', BlockerKind.HELD)]


async def test_a_hand_carried_holder_is_sealed_by_its_request(schedulers: Schedulers, tmp_path, monkeypatch):
    rig = build_rig(schedulers, tmp_path, monkeypatch)
    assert rig.scheduler.lock_table.acquire_uncontested('S', ['f.py']).acquired
    assert rig.scheduler.attempts.current('S') is None

    rig.scheduler.merge_request_opened('S')

    assert _state(rig, 'S') is AttemptState.SEALED


async def test_a_task_with_no_keys_and_no_workflow_gets_no_attempt(schedulers: Schedulers, tmp_path, monkeypatch):
    rig = build_rig(schedulers, tmp_path, monkeypatch)

    rig.scheduler.merge_request_opened('S')

    assert rig.scheduler.attempts.current('S') is None


async def test_a_restored_hold_whose_attempt_ended_is_still_released(schedulers: Schedulers, tmp_path, monkeypatch):
    rig = build_rig(schedulers, tmp_path, monkeypatch)
    _restore_recovered_request(rig, 'S', 'f.py')
    rig.scheduler.merge_request_closed('S')

    assert rig.scheduler.release_restored_hold('S')

    assert not rig.scheduler.lock_table.is_held('S')
