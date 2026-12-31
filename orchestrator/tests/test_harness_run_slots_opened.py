"""A started harness records its general run-slot count in its own event store (task 15701).

``scripts/allowance_reserve_report.py`` measures "every slot held" against this
count, so it has to be there whether or not a slot wait was ever recorded.  This
drives the real ``Harness.run`` over ``_run_loop_board.py``.
"""

from __future__ import annotations

from pathlib import Path

import pytest
from _run_loop_board import build_board_harness, fleet_dir_env

from orchestrator.event_store import EventStore, EventType

pytestmark = [pytest.mark.medium, pytest.mark.asyncio]

_UNIT = 'orchestrator-run-slots-opened-test.service'


@pytest.fixture(autouse=True)
def _fleet_dir(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    fleet_dir_env(monkeypatch, tmp_path, _UNIT)


async def _run_until_idle(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, *, general_slots: int) -> EventStore:
    """One process start with no tasks, run until idle; returns the store it wrote to."""
    h, _ = build_board_harness(tmp_path, monkeypatch, general_slots=general_slots, reserve=1, tasks=[])
    await h.run(until_idle=True)
    assert h.event_store is not None
    return h.event_store


async def test_a_run_with_no_slot_wait_records_its_general_slot_count_once(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    events = await _run_until_idle(tmp_path, monkeypatch, general_slots=3)

    opened = events.fetch_events_by_type(EventType.run_slots_opened)
    assert [(row['task_id'], row['data']) for row in opened] == [(None, {'slots': 3})]
    assert events.fetch_events_by_type(EventType.reserve_slot_wait) == []


async def test_a_restart_with_a_changed_count_records_the_new_count(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    await _run_until_idle(tmp_path, monkeypatch, general_slots=3)
    events = await _run_until_idle(tmp_path, monkeypatch, general_slots=5)

    opened = events.fetch_events_by_type_all_runs(EventType.run_slots_opened)
    assert [row['data']['slots'] for row in opened] == [3, 5]
    assert len({row['run_id'] for row in opened}) == 2
