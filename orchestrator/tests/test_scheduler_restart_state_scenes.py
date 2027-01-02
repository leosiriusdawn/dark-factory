"""Restart tests for the scheduler state the register marks rebuilt or restored and no other test restarts.

The register is ``orchestrator/src/orchestrator/scheduler_restart_state.py``.
Each test here builds a fresh Scheduler through its public constructor over
the same store or rows, and observes which task it dispatches.
"""
from __future__ import annotations

import copy
from datetime import timedelta
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock

import pytest
from _git_fixtures import README_SEED, _git, build_repo
from _hold_history_fixtures import BASE_TS, acquire, release, write_trace
from _orch_helpers import HermeticMcpSession
from _park_test_helpers import make_task
from _queued_work_launch_rig import RecordingMcpSession
from _scheduler_owner import Schedulers
from _scheduler_owner import schedulers as schedulers
from shared.scheduler_overrides import OverrideStore

from orchestrator.attempt_register import AttemptOrigin
from orchestrator.config import OrchestratorConfig
from orchestrator.event_store import EventStore
from orchestrator.recovered_merge_holds import LockRestoreReason
from orchestrator.restored_hold import RestoredHoldKind
from orchestrator.scheduler import Scheduler, SchedulerCallbacks

pytestmark = [pytest.mark.asyncio, pytest.mark.medium, pytest.mark.usefixtures('code_default_config')]

NOW = BASE_TS + timedelta(days=1)
PROCESSES = ('before the restart', 'after the restart')


def start(
    schedulers: Schedulers, project_root: Path, *, mcp_session: HermeticMcpSession | None = None, **ports: Any,
) -> Scheduler:
    """A started Scheduler of one holder per key, with *ports* passed to its constructor."""
    scheduler = schedulers.own(Scheduler(
        OrchestratorConfig(project_root=project_root, max_per_module=1, lock_depth=12),
        mcp_session=mcp_session or HermeticMcpSession(),
        wall_time_source=lambda: NOW,
        **ports,
    ))
    scheduler.finish_startup()
    return scheduler


async def pick(scheduler: Scheduler, *rows: dict) -> str | None:
    """The task *scheduler* dispatches when the task store holds *rows*."""
    scheduler.get_tasks = AsyncMock(return_value=copy.deepcopy(list(rows)))
    assignment = await scheduler.acquire_next()
    return None if assignment is None else assignment.task_id


def restore_working_hold(scheduler: Scheduler, task_id: str, key: str) -> None:
    """Hold *key* for *task_id*, as start-up does for a rejoin stamp: unlike a recovered request's hold, no start is built on it."""
    taken = scheduler.restore_hold(
        task_id, [key], reason=LockRestoreReason.REJOIN_STAMP, kind=RestoredHoldKind.WAITING_FOR_START,
        attempt_origin=AttemptOrigin.REJOIN_STAMP, waiting_since=NOW,
    )
    assert taken.acquired == (key,)


@pytest.mark.parametrize(('armed', 'winner'), [(True, None), (False, 'L')])
async def test_a_restarted_scheduler_reinstalls_a_reserve_now_park_from_its_row(
    schedulers: Schedulers, tmp_path: Path, armed: bool, winner: str | None,
) -> None:
    overrides = OverrideStore(tmp_path / 'overrides.db')
    if armed:
        overrides.set_override(str(tmp_path), 'Q', reserve_now=True)
    rows = [
        make_task('Q', 'high', ['a.py', 'b.py']),
        make_task('L', 'low', ['a.py']),
        make_task('H', 'low', ['b.py'], status='in-progress'),
    ]

    for process in PROCESSES:
        scheduler = start(schedulers, tmp_path, override_store=overrides)
        restore_working_hold(scheduler, 'H', 'b.py')

        assert await pick(scheduler, *rows) == winner, process
        assert ('Q' in scheduler.get_state_snapshot().parks) is armed, process

    if armed:
        scheduler.release('H')
        assert await pick(scheduler, *rows) == 'Q'


@pytest.mark.parametrize(('holder_depends_on', 'winner'), [(['P'], 'P'), ([], None)])
async def test_a_restarted_scheduler_does_not_count_a_hold_against_the_task_its_holder_waits_for(
    schedulers: Schedulers, tmp_path: Path, holder_depends_on: list[str], winner: str | None,
) -> None:
    holder = {**make_task('D', 'medium', ['a.py'], status='blocked'), 'dependencies': holder_depends_on}
    waited_for = make_task('P', 'medium', ['a.py'])

    for process in PROCESSES:
        scheduler = start(schedulers, tmp_path)
        restore_working_hold(scheduler, 'D', 'a.py')

        assert await pick(scheduler, holder, waited_for) == winner, process


def previous_run_holds(key: str, held_secs: float, *, first_id: int) -> list[dict[str, Any]]:
    """Three finished holds of *key*, *held_secs* each: the fewest a prediction needs."""
    rows: list[dict[str, Any]] = []
    for index in range(3):
        at = index * (held_secs + 1)
        task_id = f'{key}-{index}'
        rows += [
            acquire(first_id + 2 * index, at, task_id, [key], run_id='previous-run'),
            release(first_id + 2 * index + 1, at + held_secs, task_id, [key], run_id='previous-run'),
        ]
    return rows


@pytest.mark.parametrize(('events_kept', 'winner'), [(True, 'C'), (False, None)])
async def test_a_restarted_scheduler_predicts_holds_from_the_previous_run_s_lock_events(
    schedulers: Schedulers, tmp_path: Path, events_kept: bool, winner: str | None,
) -> None:
    """C is dispatched only through the park of P, which needs a prediction that C is done before H frees long.py."""
    events = EventStore(tmp_path / 'runs.db', 'this-run')
    if events_kept:
        write_trace(events, [
            *previous_run_holds('short.py', 100.0, first_id=1),
            *previous_run_holds('long.py', 1000.0, first_id=101),
        ])
    overrides = OverrideStore(tmp_path / 'overrides.db')
    overrides.set_override(str(tmp_path), 'P', pinned=True)

    scheduler = start(schedulers, tmp_path, event_store=events, override_store=overrides)
    restore_working_hold(scheduler, 'H', 'long.py')

    assert await pick(
        scheduler,
        make_task('H', 'medium', ['long.py'], status='blocked'),
        make_task('P', 'medium', ['long.py', 'short.py']),
        make_task('C', 'low', ['short.py']),
    ) == winner


async def test_a_restarted_scheduler_derives_a_widened_task_s_keys_from_its_row(
    schedulers: Schedulers, tmp_path: Path,
) -> None:
    session = RecordingMcpSession()
    before = start(schedulers, tmp_path, mcp_session=session)
    row = make_task('T', 'medium', ['a.py'])
    assert await pick(before, row) == 'T'
    widened = await before.handle_blast_radius_expansion(
        'T', ['a.py'], ['a.py', 'b.py'], persist_files=['a.py', 'b.py'])
    assert widened.applied
    for written in session.metadata_written('T'):
        row['metadata'].update(written)

    restarted = start(schedulers, tmp_path)

    assert await pick(restarted, row) == 'T'
    working = {**row, 'status': 'in-progress'}
    assert await pick(restarted, working, make_task('ON_B', 'medium', ['b.py'])) is None
    assert await pick(restarted, working, make_task('ON_C', 'medium', ['c.py'])) == 'ON_C'


async def test_a_restarted_scheduler_probes_the_warm_base_before_it_dispatches(
    schedulers: Schedulers, tmp_path: Path,
) -> None:
    health = AsyncMock(return_value='absent')
    callbacks = SchedulerCallbacks(warm_base_health_probe=health)
    eligible = make_task('1', 'medium', ['a.py'])

    for process in PROCESSES:
        scheduler = start(schedulers, tmp_path, callbacks=callbacks)
        assert await pick(scheduler, eligible) is None, process

    health.return_value = 'ok'
    assert await pick(scheduler, eligible) == '1'


def twin(task_id: str) -> dict:
    """A pending task on its own file, ranked with every other twin but for its id and its branch."""
    task = make_task(task_id, 'medium', [f'{task_id}.py'])
    task['metadata']['pending_since'] = (NOW - timedelta(days=2)).strftime('%Y-%m-%dT%H:%M:%S.000Z')
    return task


async def test_a_restarted_scheduler_credits_a_branch_s_work_once_its_probe_reads_git(
    schedulers: Schedulers, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv('GIT_COMMITTER_DATE', f'{int((NOW - timedelta(hours=1)).timestamp())} +0000')
    repo = build_repo(tmp_path / 'project', README_SEED)
    _git(repo, 'checkout', '-q', '-b', 'task/2')
    _git(repo, 'commit', '-q', '--allow-empty', '-m', 'work of task 2')
    _git(repo, 'checkout', '-q', 'main')
    events = EventStore(tmp_path / 'runs.db', 'this-run')

    for process in PROCESSES:
        scheduler = start(schedulers, repo, event_store=events)

        assert await pick(scheduler, twin('1'), twin('2')) == '1', f'{process}: nothing is credited before the probe reads git'
        scheduler.release('1')
        await scheduler.work_product.join()
        assert await pick(scheduler, twin('1'), twin('2')) == '2', f'{process}: the branch with work goes first'
