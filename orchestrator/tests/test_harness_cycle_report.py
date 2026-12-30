"""The run report ``Harness.run`` starts afresh after each work cycle.

A drained poll that follows a dispatch logs the cycle's summary, resets the
report and recounts the pending tasks for the next cycle.  The rig is
``_run_loop_board.py``: the real run loop over a real ``Scheduler``.
"""

from __future__ import annotations

import logging
from pathlib import Path
from unittest.mock import AsyncMock

import pytest
from _run_loop_board import build_board_harness, fleet_dir_env, plain, run_forever_until

pytestmark = [pytest.mark.asyncio, pytest.mark.medium]

_DRAINED_POLLS = 3


async def test_a_failed_count_after_a_cycle_warns_and_the_loop_keeps_polling(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture,
) -> None:
    fleet_dir_env(monkeypatch, tmp_path, 'orchestrator-cycle-report-test.service')
    h, board = build_board_harness(tmp_path, monkeypatch, general_slots=1, reserve=0, tasks=[plain('A')])
    drained = 0

    async def drive() -> None:
        nonlocal drained
        await board.until(lambda: board.started('A'), 'task A dispatches')
        h.scheduler.get_statuses = AsyncMock(return_value=({}, OSError('store down')))
        board.open_all()
        await board.until(lambda: board.finished('A'), 'task A finishes')
        drained = board.mark()

    with caplog.at_level(logging.WARNING, logger='orchestrator.harness'):
        await run_forever_until(
            h, board, drive, stop_when=lambda: board.picked_nothing_since(drained) >= _DRAINED_POLLS,
        )

    assert board.picked_nothing_since(drained) >= _DRAINED_POLLS
    assert h.report.total_tasks == 0
    (warning,) = [
        r.getMessage() for r in caplog.records
        if r.name == 'orchestrator.harness'
        and r.levelno == logging.WARNING
        and 'status read failed' in r.getMessage()
    ]
    assert 'pending tasks' in warning
    assert 'OSError: store down' in warning
