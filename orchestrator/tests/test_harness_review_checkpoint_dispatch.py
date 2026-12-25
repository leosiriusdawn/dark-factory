"""A review checkpoint starts from a merge landing and runs beside dispatch.

Drives the real ``Harness.run`` loop over a real ``Scheduler`` through
``_run_loop_board``.  The harness holds a real ``ReviewCheckpoint`` with a
focused review due and its public ``run_focused`` held until the test releases
it.  The test lands a merge the way the merge worker does, by awaiting
``Harness._note_merge_all`` (SpeculativeMergeWorker's ``on_merge_landed``
callback), which starts a checkpoint that does not finish while the test
watches the loop.  One test stubs nothing on the checkpoint: its review is
due only through the event store ``Harness.run`` wires into it.
"""

from __future__ import annotations

import asyncio
import json
from collections.abc import Iterator
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock

import pytest
from _review_checkpoint_root import review_scratch_root
from _review_landings import record_landing
from _run_loop_board import (
    Board,
    build_board_harness,
    fleet_dir_env,
    plain,
    run_driven,
    run_ready_callbacks,
    until,
)
from shared.cli_result import AgentResult
from shared.project_layout import scheduler_state_json
from shared.scheduler_state import SchedulerStateSnapshot

from orchestrator.config import ReviewConfig
from orchestrator.event_store import EventType
from orchestrator.harness import Harness
from orchestrator.review_cadence import ReviewMode
from orchestrator.review_checkpoint import ReviewCheckpoint, ReviewOutcome, ReviewReport
from orchestrator.verify import VerifyResult

pytestmark = [pytest.mark.asyncio, pytest.mark.medium]

_UNIT = 'orchestrator-review-checkpoint-dispatch-test.service'
_PHASE1_PASSED = VerifyResult(
    passed=True, summary='OK', test_output='', lint_output='', type_output='',
)


@pytest.fixture(autouse=True)
def _fleet_dir(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    fleet_dir_env(monkeypatch, tmp_path, _UNIT)


@pytest.fixture
def review_root() -> Iterator[Path]:
    with review_scratch_root('df-harness-review-dispatch-') as root:
        yield root


def _reviews_running() -> list[asyncio.Task]:
    return [task for task in asyncio.all_tasks() if task.get_name() == 'review-checkpoint']


@dataclass(frozen=True)
class _Scene:
    harness: Harness
    board: Board
    entered: asyncio.Event
    release: asyncio.Event
    runs: list[str] = field(default_factory=list)

    async def land(self, task_id: str) -> None:
        """Land *task_id*'s merge the way the merge worker reports it: through its on_merge_landed callback."""
        await self.harness._note_merge_all(task_id, f'base-{task_id}', f'head-{task_id}')

    async def start_checkpoint(self) -> None:
        """Land task 1's merge, which starts a review checkpoint; return once a tick begun since then completes.

        A tick already in flight when the checkpoint starts could pick up work
        filed afterwards, so the test files only after a fresh tick.
        """
        await self.board.until(lambda: self.board.started('1'), 'task 1 dispatches')
        await self.land('1')
        self.board.gates['1'].set()
        await until(self.entered.is_set, 'task 1 landing starts a review checkpoint')
        checkpoint_running = self.board.mark()
        await self.board.until(
            lambda: bool(self.board.ticks_since(checkpoint_running)),
            'the run loop ticks while the review checkpoint runs',
        )


def _held_checkpoint_scene(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> _Scene:
    h, board = build_board_harness(
        tmp_path, monkeypatch, general_slots=2, reserve=0, tasks=[plain('1')],
    )
    h.git_ops.get_merge_diff_files = AsyncMock(return_value=([], None))
    checkpoint = ReviewCheckpoint(h.config, mcp=MagicMock(), usage_gate=None)
    scene = _Scene(h, board, asyncio.Event(), asyncio.Event())

    async def held_run_focused() -> ReviewReport:
        scene.runs.append('focused')
        scene.entered.set()
        await scene.release.wait()
        return ReviewReport(
            review_id='held', mode=ReviewMode.FOCUSED, phase1=_PHASE1_PASSED,
            outcome=ReviewOutcome.RAN, briefing_missing=False,
        )

    monkeypatch.setattr(checkpoint, 'due_review', lambda now: ReviewMode.FOCUSED)
    monkeypatch.setattr(checkpoint, 'run_focused', held_run_focused)
    h.review_checkpoint = checkpoint
    return scene


async def test_a_ready_task_dispatches_into_a_free_slot_while_a_checkpoint_runs(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    scene = _held_checkpoint_scene(tmp_path, monkeypatch)
    board = scene.board

    async def drive() -> None:
        try:
            await scene.start_checkpoint()
            board.file(plain('2'))
            await board.until(
                lambda: board.started('2'), 'task 2 dispatches while the review checkpoint runs',
            )
        finally:
            scene.release.set()

    await run_driven(scene.harness, board, drive)


async def test_the_scheduler_snapshot_advances_while_a_checkpoint_runs(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    scene = _held_checkpoint_scene(tmp_path, monkeypatch)
    board = scene.board
    # A tick with nothing ready writes no snapshot, so task 2's dispatch is the
    # one write that can show it: the write throttle must not swallow it.
    monkeypatch.setattr(board.scheduler.config, 'snapshot_min_write_interval_secs', 0.0)
    snapshot_path = scheduler_state_json(tmp_path)

    def snapshot_shows_task_2_holding_since(checkpoint_started: datetime) -> bool:
        if not snapshot_path.exists():
            return False
        snapshot = SchedulerStateSnapshot.from_json(json.loads(snapshot_path.read_text()))
        return (
            '2' in snapshot.held_by_task
            and snapshot.snapshot_at is not None
            and snapshot.snapshot_at > checkpoint_started
        )

    async def drive() -> None:
        try:
            await scene.start_checkpoint()
            checkpoint_started = datetime.now(UTC)
            board.file(plain('2'))
            await board.until(
                lambda: snapshot_shows_task_2_holding_since(checkpoint_started),
                'the scheduler snapshot, written while the review checkpoint runs, shows task 2',
            )
        finally:
            scene.release.set()

    await run_driven(scene.harness, board, drive)


async def test_the_loop_waits_out_a_landing_review_and_tallies_it(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    scene = _held_checkpoint_scene(tmp_path, monkeypatch)
    board = scene.board

    async def drive() -> None:
        try:
            await scene.start_checkpoint()
            await board.until(lambda: not board.live, 'task 1 finishes, leaving only the review live')
            only_the_review = board.mark()
            await board.until(
                lambda: len(board.ticks_since(only_the_review)) >= 2,
                'the --until-idle loop keeps polling while the review runs',
            )
        finally:
            scene.release.set()

    await run_driven(scene.harness, board, drive)

    assert scene.runs == ['focused']
    assert scene.harness.report.review_checkpoints == 1


async def test_a_second_landing_while_a_review_runs_starts_none(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    scene = _held_checkpoint_scene(tmp_path, monkeypatch)
    observed: dict[str, int] = {}

    async def drive() -> None:
        try:
            await scene.start_checkpoint()
            await scene.land('2')
            await run_ready_callbacks()
            observed['running'] = len(_reviews_running())
        finally:
            scene.release.set()

    await run_driven(scene.harness, scene.board, drive)

    assert observed == {'running': 1}
    assert scene.runs == ['focused']


async def test_a_landing_while_the_harness_drains_starts_no_review(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    scene = _held_checkpoint_scene(tmp_path, monkeypatch)
    scene.harness._draining = True

    await scene.land('1')
    await run_ready_callbacks()

    assert _reviews_running() == []
    assert scene.runs == []


async def test_a_landing_without_a_review_checkpoint_starts_no_review(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    scene = _held_checkpoint_scene(tmp_path, monkeypatch)
    scene.harness.review_checkpoint = None

    await scene.land('1')
    await run_ready_callbacks()

    assert _reviews_running() == []


async def test_a_done_slot_report_does_not_reach_the_checkpoint(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    h, board = build_board_harness(
        tmp_path, monkeypatch, general_slots=1, reserve=0, tasks=[plain('1')],
    )
    checkpoint = MagicMock(spec=ReviewCheckpoint)
    h.review_checkpoint = checkpoint

    async def drive() -> None:
        await board.until(lambda: board.started('1'), 'task 1 dispatches')
        board.gates['1'].set()

    await run_driven(h, board, drive)

    assert h.report.completed == 1
    checkpoint.due_review.assert_not_called()
    checkpoint.run_focused.assert_not_called()
    checkpoint.run_full.assert_not_called()


class _CostStoreThatFailsToOpen:
    def __init__(self, db_path: Path) -> None:
        raise OSError('cost store unavailable')


@pytest.mark.parametrize('cost_store_opens', [True, False], ids=['cost-store', 'no-cost-store'])
async def test_landings_make_a_review_due_through_the_event_store_the_run_wires(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, review_root: Path, cost_store_opens: bool,
) -> None:
    """Nothing on the checkpoint is stubbed: only Harness.run's wiring lets it read the landings."""
    h, board = build_board_harness(
        tmp_path, monkeypatch, general_slots=1, reserve=0, tasks=[plain('1')],
    )
    h.git_ops.get_merge_diff_files = AsyncMock(return_value=([], None))
    if not cost_store_opens:
        monkeypatch.setattr('orchestrator.harness.CostStore', _CostStoreThatFailsToOpen)
    interval = 2
    review_config = h.config.model_copy(update={
        'project_root': review_root,
        'review': ReviewConfig(
            interval=interval, full_review_on_complete=False,
            reports_dir=str(tmp_path / 'reports'),
        ),
    })
    mcp = MagicMock()
    mcp.mcp_config_json.return_value = {'mcpServers': {}}
    h.review_checkpoint = ReviewCheckpoint(review_config, mcp=mcp, usage_gate=None)
    reviewer = AsyncMock(return_value=AgentResult(
        success=True, output='', subtype='success',
        structured_output={'findings': [], 'summary': 'ok'},
    ))
    monkeypatch.setattr('orchestrator.review_checkpoint.invoke_with_cap_retry', reviewer)
    monkeypatch.setattr(
        'orchestrator.review_checkpoint.run_full_verification', AsyncMock(return_value=_PHASE1_PASSED),
    )
    landed: list[int] = []

    async def drive() -> None:
        await board.until(lambda: board.started('1'), 'task 1 dispatches')
        assert h.event_store is not None
        landed.extend(record_landing(h.event_store, f'landed-{n}', None) for n in range(interval))
        await h._note_merge_all('landed-1', 'base-landed-1', 'head-landed-1')
        await until(lambda: h.report.review_checkpoints == 1, 'the landings start a review that runs')
        board.gates['1'].set()

    await run_driven(h, board, drive)

    assert reviewer.await_count == 1
    assert (h.cost_store is not None) is cost_store_opens
    assert h.event_store is not None
    [run] = h.event_store.fetch_events_by_type_all_runs(EventType.review_checkpoint_run, fire_safe=False)
    assert run['data']['mode'] == 'focused'
    assert run['data']['reviewed_through'] == landed[-1]
    assert run['data']['landings_covered'] == interval
