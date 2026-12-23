"""The drained-queue stranded sweep runs once per work cycle, not on every idle poll (task 6656).

``Harness.run``'s drained branch used to call
``_reconcile_stranded_in_progress(mid_run=True)`` on every idle poll, at two
``get_task`` reads per held blocked or in-progress task, though the
stranded-reconcile background service already runs that pass every
``stranded_reconcile_interval_secs``.  Strands are left by work ending, so the
drained branch now sweeps on the first drained poll after a dispatch only.

The rig is ``_run_loop_board.py``: the real run loop over a real
``Scheduler``, with the stranded sweep stubbed and counted by
``Board.drained_sweeps``.  The startup sweep passes no ``mid_run`` and is not
counted, and the background service's first pass is 900 s away.
"""

from __future__ import annotations

from pathlib import Path

import pytest
from _run_loop_board import (
    Board,
    build_board_harness,
    fleet_dir_env,
    plain,
    run_driven,
    run_forever_until,
)

pytestmark = [pytest.mark.asyncio, pytest.mark.medium]

_UNIT = 'orchestrator-drained-stranded-sweep-test.service'
_DRAINED_POLLS = 3


@pytest.fixture(autouse=True)
def _fleet_dir(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    fleet_dir_env(monkeypatch, tmp_path, _UNIT)


async def _finish(board: Board, tid: str) -> int:
    """Wait until *tid*'s slot has ended; returns the epoch whose ticks all come after it."""
    await board.until(lambda: board.finished(tid), f'task {tid} dispatches and finishes')
    return board.mark()


async def test_dead_idle_polls_after_a_work_cycle_sweep_once(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    h, board = build_board_harness(tmp_path, monkeypatch, general_slots=1, reserve=0, tasks=[plain('A')])
    drained = 0

    async def drive() -> None:
        nonlocal drained
        board.open_all()
        drained = await _finish(board, 'A')

    await run_forever_until(
        h, board, drive, stop_when=lambda: board.picked_nothing_since(drained) >= _DRAINED_POLLS,
    )

    assert board.drained_sweeps() == 1


async def test_a_new_work_cycle_earns_one_more_drained_sweep(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    h, board = build_board_harness(tmp_path, monkeypatch, general_slots=1, reserve=0, tasks=[plain('A')])
    drained = 0

    async def drive() -> None:
        nonlocal drained
        board.open_all()
        after_a = await _finish(board, 'A')
        await board.until(
            lambda: board.picked_nothing_since(after_a) >= _DRAINED_POLLS,
            f'the run loop polls its drained queue {_DRAINED_POLLS} times after A',
        )
        board.file(plain('B'))
        drained = await _finish(board, 'B')

    await run_forever_until(
        h, board, drive, stop_when=lambda: board.picked_nothing_since(drained) >= _DRAINED_POLLS,
    )

    assert board.drained_sweeps() == 2


async def test_a_run_that_never_dispatches_makes_no_drained_sweep(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    h, board = build_board_harness(tmp_path, monkeypatch, general_slots=1, reserve=0, tasks=[])

    async def drive() -> None:
        return None

    await run_forever_until(
        h, board, drive, stop_when=lambda: board.picked_nothing_since(0) >= _DRAINED_POLLS,
    )

    assert board.drained_sweeps() == 0


async def test_until_idle_exit_still_sweeps_after_work(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    """--until-idle sweeps before exiting, so a strand left by the run's own work is not left for the next start."""
    h, board = build_board_harness(tmp_path, monkeypatch, general_slots=1, reserve=0, tasks=[plain('A')])

    async def drive() -> None:
        board.open_all()

    await run_driven(h, board, drive)

    assert board.finished('A')
    assert board.drained_sweeps() == 1
