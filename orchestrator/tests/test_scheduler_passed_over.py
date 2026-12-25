"""Every still-waiting candidate ranked above a ranked scan's winner is recorded as passed over.

plans/scheduler-dispatch-scoring-and-lock-layer-prd.md C8 (task 3825). The
tick's dispatch order is its ranking's ``by_rank``: the pinned tier by pin
order, then score. When a ranked scan, in the pin phase or the scored phase,
dispatches a winner, every live candidate ranked above it gains one pass-over
in the snapshot's ``passed_over_counts``. A scan with no winner records
nobody. The count is observability only: it reaches no skip count, no
lock-refusal count, no park and no pin.

Every module is a single-segment ``.py`` file, so its lock key is its own name.
Holders take their locks through ``lock_table.try_acquire`` and appear in the
task list as ``in-progress``: they are never candidates.
"""

from __future__ import annotations

import asyncio
import copy
import logging
from datetime import UTC, datetime
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock

import pytest
from _orch_helpers import HermeticMcpSession
from _park_test_helpers import ParkWorld, event_data_for, event_payloads, make_task, park_world
from _psi_admission_yaml import cpu_arm_cfg
from _recording_event_store import _RecordingEventStore
from _scheduler_owner import Schedulers
from _scheduler_owner import schedulers as schedulers
from shared.project_layout import scheduler_state_json
from shared.psi import PsiSample
from shared.scheduler_state import read_scheduler_state_checked

from orchestrator.config import OrchestratorConfig
from orchestrator.eligibility_clock import EligibilityClockStore
from orchestrator.scheduler import Scheduler
from orchestrator.starvation_state import StarvationStateStore

pytestmark = pytest.mark.asyncio


class _Queue:
    """The task list a scheduler reads; a dispatched winner turns ``in-progress``."""

    def __init__(self, scheduler: Scheduler, tasks: list[dict]) -> None:
        self.tasks = {str(task['id']): task for task in tasks}
        scheduler.get_tasks = AsyncMock(
            side_effect=lambda **_: [copy.deepcopy(task) for task in self.tasks.values()],
        )

    async def tick(self, scheduler: Scheduler) -> str | None:
        result = await scheduler.acquire_next()
        if result is None:
            return None
        self.tasks[result.task_id]['status'] = 'in-progress'
        return result.task_id


def _holder_world(
    schedulers: Schedulers, tmp_path: Path, tasks: list[dict], **world_args: Any,
) -> tuple[ParkWorld, _Queue]:
    """H holds a.py, ahead of *tasks*."""
    w = park_world(schedulers, tmp_path, **world_args)
    assert w.scheduler.lock_table.try_acquire('H', ['a.py'])
    queue = _Queue(w.scheduler, [make_task('H', 'low', ['a.py'], status='in-progress'), *tasks])
    return w, queue


def _blocked_pair_world(
    schedulers: Schedulers, tmp_path: Path, winners: int, **world_args: Any,
) -> tuple[ParkWorld, _Queue]:
    """T (critical) and U (high) need a.py, which H holds; W1..Wn (low, a free module each) can each win a tick."""
    return _holder_world(schedulers, tmp_path, [
        make_task('T', 'critical', ['a.py']),
        make_task('U', 'high', ['a.py']),
        *(make_task(f'W{i}', 'low', [f'w{i}.py']) for i in range(1, winners + 1)),
    ], **world_args)


async def _dispatch_winners(w: ParkWorld, queue: _Queue, first: int, last: int) -> None:
    for i in range(first, last + 1):
        assert await queue.tick(w.scheduler) == f'W{i}', f'tick {i}: W{i} is the best free candidate'


async def test_every_candidate_above_the_winner_is_passed_over_in_the_served_snapshot(
    schedulers: Schedulers, tmp_path: Path,
):
    w, queue = _holder_world(schedulers, tmp_path, [
        make_task('T1', 'critical', ['a.py']),
        *(make_task(f'T{i}', 'high', ['a.py']) for i in range(2, 7)),
        make_task('W', 'low', ['w.py']),
        make_task('Y', 'polish', ['y.py']),
    ], state_snapshot_path=scheduler_state_json(tmp_path))

    assert await queue.tick(w.scheduler) == 'W', 'T1..T6 are lock-blocked by H, so rank 7 dispatches'
    await w.scheduler.flush_state_snapshot()

    served = await asyncio.to_thread(read_scheduler_state_checked, tmp_path, now=datetime.now(UTC))
    assert served.passed_over_counts == {f'T{i}': 1 for i in range(1, 7)}, (
        'ranks 1-6 were passed over; the winner and the candidate below it were not'
    )


async def test_a_scan_with_no_winner_passes_nobody_over(schedulers: Schedulers, tmp_path: Path):
    w, queue = _holder_world(schedulers, tmp_path, [make_task('T', 'high', ['a.py'])])

    for tick in range(3):
        assert await queue.tick(w.scheduler) is None, f'tick {tick}: T is blocked by H'

    snapshot = w.scheduler.get_state_snapshot()
    assert snapshot.passed_over_counts == {}, 'nothing lower-ranked ran instead of T'
    assert snapshot.skip_counts == {'T': 3}, 'premise: the score-top still accrues its skip'


def _idle_psi() -> PsiSample:
    return PsiSample(cpu_some10=0.0, mem_some10=0.0, mem_full10=0.0, io_some10=0.0, read_ok=True)


def _saturated_psi() -> PsiSample:
    """cpu_some10 over cpu_arm_cfg's 85.0 threshold."""
    return PsiSample(cpu_some10=90.0, mem_some10=0.0, mem_full10=0.0, io_some10=0.0, read_ok=True)


async def test_a_psi_deferred_candidate_above_an_exempt_winner_is_passed_over_but_not_lock_refused(
    schedulers: Schedulers, tmp_path: Path,
):
    watchdog_db = tmp_path / 'scheduler_eligibility.db'
    config = OrchestratorConfig(
        max_per_module=1, lock_depth=2, project_root=tmp_path, psi_admission=cpu_arm_cfg(),
    )
    scheduler = schedulers.own(Scheduler(
        config,
        event_store=_RecordingEventStore(),
        eligibility_clock_store=EligibilityClockStore(watchdog_db),
        mcp_session=HermeticMcpSession(),
    ))
    scheduler.finish_startup()
    scheduler._read_psi_sample = _idle_psi
    queue = _Queue(scheduler, [make_task('H1', 'high', ['h1.py'])])
    assert await queue.tick(scheduler) == 'H1', 'premise: one heavy task is in flight'

    scheduler._read_psi_sample = _saturated_psi
    deterministic = make_task('D', 'low', ['d.py'])
    deterministic['metadata']['task_kind'] = 'deterministic'
    queue.tasks.update(H2=make_task('H2', 'high', ['h2.py']), D=deterministic)

    assert await queue.tick(scheduler) == 'D', 'the hold defers heavy H2; exempt D dispatches'
    assert scheduler.get_state_snapshot().passed_over_counts == {'H2': 1}
    assert 'H2' not in StarvationStateStore(watchdog_db).load(str(config.project_root)).refusals, (
        'a PSI deferral is no lock refusal: the count does not reach the watchdog'
    )


async def test_the_count_is_observability_only_across_repeated_scans(schedulers: Schedulers, tmp_path: Path):
    w, queue = _blocked_pair_world(schedulers, tmp_path, winners=4)

    await _dispatch_winners(w, queue, 1, 4)

    snapshot = w.scheduler.get_state_snapshot()
    assert snapshot.passed_over_counts == {'T': 4, 'U': 4}
    assert snapshot.skip_counts == {'T': 4}, 'only the score-top skips: U is passed over, never skip-bumped'
    assert {event['task_id'] for event in event_payloads(w.store, 'task_skipped')} == {'T'}
    assert w.scheduler.lock_table.snapshot_parks() == {}, 'a pass-over parks no module'
    assert event_payloads(w.store, 'reservation_installed') == []
    assert w.overrides.get_pin_queue(w.root) == [], 'a pass-over pins nobody'


async def test_a_dispatch_ends_the_count(schedulers: Schedulers, tmp_path: Path):
    w, queue = _blocked_pair_world(schedulers, tmp_path, winners=4)
    await _dispatch_winners(w, queue, 1, 4)

    w.scheduler.lock_table.release('H')
    del queue.tasks['H']
    assert await queue.tick(w.scheduler) == 'T', 'a.py is free: the top dispatches'

    assert w.scheduler.get_state_snapshot().passed_over_counts == {'U': 4}, (
        'T dispatched, so its count ends; U is below the winner, so its count stands'
    )


@pytest.mark.parametrize('departure', ['absent', 'cancelled'])
async def test_the_stale_sweep_ends_the_count(schedulers: Schedulers, tmp_path: Path, departure: str):
    w, queue = _blocked_pair_world(schedulers, tmp_path, winners=5)
    await _dispatch_winners(w, queue, 1, 4)
    assert w.scheduler.get_state_snapshot().passed_over_counts['U'] == 4, 'premise: U is counted'

    if departure == 'absent':
        del queue.tasks['U']
    else:
        queue.tasks['U']['status'] = 'cancelled'
    await _dispatch_winners(w, queue, 5, 5)

    assert w.scheduler.get_state_snapshot().passed_over_counts == {'T': 5}, 'U left the candidates'


async def test_leaving_the_candidates_ends_the_count(schedulers: Schedulers, tmp_path: Path):
    w, queue = _blocked_pair_world(schedulers, tmp_path, winners=4)
    await _dispatch_winners(w, queue, 1, 2)
    assert w.scheduler.get_state_snapshot().passed_over_counts['U'] == 2, 'premise: U is counted'

    queue.tasks['U']['status'] = 'blocked'
    await _dispatch_winners(w, queue, 3, 3)
    queue.tasks['U']['status'] = 'pending'
    await _dispatch_winners(w, queue, 4, 4)

    assert w.scheduler.get_state_snapshot().passed_over_counts == {'T': 4, 'U': 1}, (
        'U stayed in the task list but left the candidates while blocked: only the scan since it returned counts'
    )


async def test_an_empty_candidate_tick_ends_every_count(schedulers: Schedulers, tmp_path: Path):
    w, queue = _blocked_pair_world(schedulers, tmp_path, winners=2)
    await _dispatch_winners(w, queue, 1, 1)
    assert w.scheduler.get_state_snapshot().passed_over_counts == {'T': 1, 'U': 1}, 'premise: both are counted'

    for tid in ('T', 'U'):
        queue.tasks[tid]['status'] = 'blocked'
    del queue.tasks['W2']
    assert await queue.tick(w.scheduler) is None, 'premise: no candidate survives the gates'

    assert w.scheduler.get_state_snapshot().passed_over_counts == {}, (
        'a tick that ends before any select phase still sees T and U leave the candidates'
    )


async def test_a_blocked_pin_is_passed_over_by_an_unpinned_winner(schedulers: Schedulers, tmp_path: Path):
    w, queue = _holder_world(schedulers, tmp_path, [
        make_task('P', 'low', ['a.py']),
        make_task('W', 'high', ['w.py']),
    ], pinned=('P',))

    assert await queue.tick(w.scheduler) == 'W', 'pinned P is lock-blocked by H; W dispatches in the scored phase'

    assert w.scheduler.get_state_snapshot().passed_over_counts == {'P': 1}, (
        'the pinned tier heads the one dispatch order'
    )


async def test_a_pin_phase_winner_passes_over_the_pins_ranked_above_it(schedulers: Schedulers, tmp_path: Path):
    w, queue = _holder_world(schedulers, tmp_path, [
        make_task('P1', 'high', ['a.py']),
        make_task('P2', 'high', ['p2.py']),
    ], pinned=('P1', 'P2'))

    assert await queue.tick(w.scheduler) == 'P2', 'P1 is lock-blocked by H; P2 dispatches in the pin phase'

    assert w.scheduler.get_state_snapshot().passed_over_counts == {'P1': 1}


# ---------------------------------------------------------------------------
# task_passed_over: emitted at stride multiples, the INV-4 storm escape
# ---------------------------------------------------------------------------


async def test_task_passed_over_is_emitted_at_each_stride_multiple(schedulers: Schedulers, tmp_path: Path):
    w, queue = _blocked_pair_world(schedulers, tmp_path, winners=5, passed_over_event_stride=2)

    await _dispatch_winners(w, queue, 1, 5)

    assert event_data_for(w.store, 'task_passed_over', 'T') == [
        {'passed_over_count': 2, 'stride': 2, 'rank': 1, 'dispatched_task_id': 'W2'},
        {'passed_over_count': 4, 'stride': 2, 'rank': 1, 'dispatched_task_id': 'W4'},
    ]
    assert [(d['passed_over_count'], d['rank']) for d in event_data_for(w.store, 'task_passed_over', 'U')] == [
        (2, 2), (4, 2),
    ], 'U is ranked second, below T'


@pytest.mark.usefixtures('code_default_config')
async def test_the_default_stride_emits_nothing_while_the_snapshot_carries_every_count(
    schedulers: Schedulers, tmp_path: Path,
):
    w, queue = _blocked_pair_world(schedulers, tmp_path, winners=5)
    assert w.scheduler.config.passed_over_event_stride == 100, 'premise: the code default'

    await _dispatch_winners(w, queue, 1, 5)

    assert event_payloads(w.store, 'task_passed_over') == []
    assert w.scheduler.get_state_snapshot().passed_over_counts == {'T': 5, 'U': 5}


async def test_the_stride_is_read_at_each_emission(schedulers: Schedulers, tmp_path: Path):
    w, queue = _blocked_pair_world(schedulers, tmp_path, winners=6, passed_over_event_stride=2)
    await _dispatch_winners(w, queue, 1, 2)

    w.scheduler.config.passed_over_event_stride = 3  # validated assignment, as a hot reload applies it
    await _dispatch_winners(w, queue, 3, 6)

    emitted = [(d['passed_over_count'], d['stride']) for d in event_data_for(w.store, 'task_passed_over', 'T')]
    assert emitted == [(2, 2), (3, 3), (6, 3)], 'ticks 3-6 emit at the new stride'


async def test_a_recording_failure_never_aborts_the_dispatch(
    schedulers: Schedulers, tmp_path: Path, caplog: pytest.LogCaptureFixture,
):
    w, queue = _blocked_pair_world(schedulers, tmp_path, winners=1)
    # Past validation, as no reload could set it: record_scan refuses it.
    object.__setattr__(w.scheduler.config, 'passed_over_event_stride', 0)

    with caplog.at_level(logging.WARNING, logger='orchestrator.scheduler'):
        assert await queue.tick(w.scheduler) == 'W1', 'the claimed winner still dispatches'

    assert 'W1' in w.scheduler.lock_table.snapshot_held_by_task(), 'W1 holds its lock'
    assert any(
        record.levelno == logging.WARNING and record.exc_info and record.exc_info[0] is ValueError
        for record in caplog.records
    ), 'the failure is logged as a WARNING carrying the refused stride'
    assert event_payloads(w.store, 'task_passed_over') == []
