"""The fleet-pause floor: when the fleet last resumed from a usage pause (task 4589)."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

from orchestrator.pause_floor import PauseFloor

_T0 = datetime(2026, 12, 11, 3, 0, tzinfo=UTC)


def _at(secs: float) -> datetime:
    return _T0 + timedelta(seconds=secs)


def test_a_fresh_floor_observing_a_running_fleet_reports_running_with_no_resume():
    floor = PauseFloor()

    assert floor.observe(paused=False, now=_at(0)) is True
    assert floor.resumed_at is None


def test_a_paused_observation_reports_not_running_and_leaves_resumed_at_unchanged():
    floor = PauseFloor()

    assert floor.observe(paused=True, now=_at(10)) is False
    assert floor.resumed_at is None


def test_the_first_running_observation_after_a_pause_records_the_resume_once():
    floor = PauseFloor()
    floor.observe(paused=True, now=_at(10))

    assert floor.observe(paused=False, now=_at(20)) is True
    assert floor.resumed_at == _at(20)

    assert floor.observe(paused=False, now=_at(30)) is True
    assert floor.resumed_at == _at(20)


def test_a_second_pause_and_resume_moves_the_floor_to_the_new_resume():
    floor = PauseFloor()
    floor.observe(paused=True, now=_at(10))
    floor.observe(paused=False, now=_at(20))

    assert floor.observe(paused=True, now=_at(40)) is False
    assert floor.resumed_at == _at(20)
    assert floor.observe(paused=False, now=_at(50)) is True
    assert floor.resumed_at == _at(50)
