"""A ``_spec-`` lane's seed lock wait: one budget per acquire, a holder named on timeout.

A seed that times out on a lane lock names the kernel holder and tries another
FREE lane (task 13115). The waits of one acquire share one budget, injected as
a SpecLaneSeedLockWait: a held lane with a FREE alternative gets the short
wait, the last candidate waits for its holder, and a spent budget try-locks
(task 7826).

Real git, a real seed script and a genuinely foreign holder: a ``flock(1)``
subprocess in its own session holds ``<lane>.lock``. A seed queued on that lock
is seen through the kernel's own waiter rows, never by sleeping.
"""

from __future__ import annotations

import asyncio
import logging
import os
import subprocess
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path

import pytest
from _cold_fallback_fixtures import ReportedStores, bound_reporter
from _flock_waiters import a_child_flock_waits_on
from _git import run as _run
from _orch_helpers import wait_responsive
from _poll_responsive import poll_responsive
from _seed_script_stubs import (
    BLOCKING_TARGET_MODE_SEED_SCRIPT,
    CURRENT_LOCKING_SEED_SCRIPT,
    arm_seed_block,
    commit_seed_script,
    make_seed_test_repo,
    warm_pool_git_config,
)
from shared.testing_own_time import exited_unreaped, wait_on_own_time

from orchestrator.cold_fallback import ColdFallbackSite, ShortfallReason
from orchestrator.git_ops import GitOps
from orchestrator.spec_lane_seed_lock_wait import SpecLaneSeedLockWait
from orchestrator.verify_cancel import lane_lock_path
from orchestrator.warm_lane_pool import LaneState, WarmLanePool

pytestmark = [
    pytest.mark.medium,
    pytest.mark.timing(reason='the seed lane-lock bounded wait expiring is the behaviour under test'),
]

#: A half-second budget: the first lane waits it out, any later lane only try-locks.
_HALF_SECOND = SpecLaneSeedLockWait(budget_secs=0.5, while_another_lane_free_secs=0.5)

#: A budget no test outlasts, and no wait at all while another FREE lane remains.
_WAIT_ONLY_ON_THE_LAST_LANE = SpecLaneSeedLockWait(
    budget_secs=3600.0, while_another_lane_free_secs=0.0,
)

#: CURRENT_LOCKING_SEED_SCRIPT, except that seeding ``_spec-1`` fails with rc 1.
_SPEC_1_SEED_FAULT_SCRIPT = CURRENT_LOCKING_SEED_SCRIPT.replace(
    'mkdir -p "$lane_dir/target"',
    'case "$lane_dir" in *_spec-1) echo "seed fault" >&2; exit 1 ;; esac\n'
    'mkdir -p "$lane_dir/target"',
)
assert _SPEC_1_SEED_FAULT_SCRIPT != CURRENT_LOCKING_SEED_SCRIPT

#: Own-time budget for the SIGKILLed holder to exit; see shared/testing_own_time.py.
_HOLDER_REAP_OWN_TIME_SECS = 5.0


@contextmanager
def _foreign_lane_lock_holder(lock_path: Path, marker: int) -> Iterator[subprocess.Popen[str]]:
    lock_path.parent.mkdir(parents=True, exist_ok=True)
    child = subprocess.Popen(
        ['flock', '--no-fork', '-x', str(lock_path), 'sh', '-c', f'echo held; exec sleep {marker}'],
        stdout=subprocess.PIPE, text=True, start_new_session=True,
    )
    try:
        assert child.stdout is not None
        assert child.stdout.readline() == 'held\n'
        yield child
    finally:
        child.kill()
        if child.returncode is None:
            wait_on_own_time(
                child.pid, lambda: exited_unreaped(child.pid),
                budget=_HOLDER_REAP_OWN_TIME_SECS,
            )
        child.wait()
        if child.stdout is not None:
            child.stdout.close()


async def _head(repo: Path) -> str:
    _, sha, _ = await _run(['git', 'rev-parse', 'HEAD'], cwd=repo)
    return sha.strip()


async def _staged_spec_git_ops(
    tmp_path: Path, *, size: int, lock_wait: SpecLaneSeedLockWait,
    seed_script: str = CURRENT_LOCKING_SEED_SCRIPT,
) -> tuple[GitOps, ReportedStores, str]:
    repo = make_seed_test_repo(tmp_path)
    await commit_seed_script(repo, seed_script)
    stores = bound_reporter(tmp_path / 'stores')
    git_ops = GitOps(
        warm_pool_git_config(), repo,
        merge_spec_warm_lane_pool_size=size, cold_fallbacks=stores.reporter,
        spec_lane_seed_lock_wait=lock_wait,
    )
    return git_ops, stores, await _head(repo)


def _spec_pool(git_ops: GitOps) -> WarmLanePool:
    pool = git_ops.spec_warm_lane_pool
    assert pool is not None
    return pool


def _warnings(caplog: pytest.LogCaptureFixture) -> list[str]:
    return [r.getMessage() for r in caplog.records if r.levelno == logging.WARNING]


def _lock_inode(lane: Path) -> int:
    return os.stat(lane_lock_path(lane)).st_ino


async def _kill_once_a_seed_queues(lane: Path, holder: subprocess.Popen[str]) -> None:
    inode = _lock_inode(lane)
    await poll_responsive(
        lambda: a_child_flock_waits_on(os.getpid(), inode),
        label=f'a seed queued on {lane.name}.lock',
    )
    holder.kill()


@pytest.mark.asyncio
async def test_a_held_lane_lock_builds_cold_and_the_record_names_the_holder(
    tmp_path: Path, caplog: pytest.LogCaptureFixture,
) -> None:
    git_ops, stores, head = await _staged_spec_git_ops(tmp_path, size=1, lock_wait=_HALF_SECOND)
    pool = _spec_pool(git_ops)
    [lane] = pool.lane_paths()

    with (
        _foreign_lane_lock_holder(lane_lock_path(lane), 3517) as child,
        caplog.at_level(logging.WARNING, logger='orchestrator'),
    ):
        _, warm = await git_ops.acquire_spec_lane(head)

    assert warm is False
    [record] = stores.pending(ColdFallbackSite.SPEC_LANE, ShortfallReason.SEED_LANE_LOCK_TIMEOUT)
    for fact in (f'pid {child.pid}', 'sleep 3517', '_spec-0: seed waited 0.5s'):
        assert fact in record.detail
    [event] = stores.events()
    assert f'pid {child.pid}' in event['detail']
    assert 'sleep 3517' in event['detail']
    assert any(
        f'pid {child.pid}' in message and 'sleep 3517' in message
        for message in _warnings(caplog)
    )
    assert any('_seed_warm_lane: timed out' in message for message in _warnings(caplog))
    assert pool.state(lane) is LaneState.FREE


@pytest.mark.asyncio
async def test_a_held_lane_lock_falls_over_to_the_other_free_lane_warm(
    tmp_path: Path, caplog: pytest.LogCaptureFixture,
) -> None:
    git_ops, stores, head = await _staged_spec_git_ops(tmp_path, size=2, lock_wait=_HALF_SECOND)
    pool = _spec_pool(git_ops)
    held, other = pool.lane_paths()

    with (
        _foreign_lane_lock_holder(lane_lock_path(held), 3517) as child,
        caplog.at_level(logging.WARNING, logger='orchestrator'),
    ):
        acquired = await git_ops.acquire_spec_lane(head)

    assert acquired == (other, True)
    assert pool.state(held) is LaneState.FREE
    assert pool.state(other) is LaneState.ASSIGNED
    assert stores.all_pending() == []
    assert stores.events() == []
    assert any(
        '_spec-0' in message and f'pid {child.pid}' in message and 'sleep 3517' in message
        for message in _warnings(caplog)
    )


@pytest.mark.asyncio
async def test_every_free_lane_held_builds_cold_and_the_record_names_each_holder(
    tmp_path: Path,
) -> None:
    git_ops, stores, head = await _staged_spec_git_ops(tmp_path, size=2, lock_wait=_HALF_SECOND)
    pool = _spec_pool(git_ops)
    lane0, lane1 = pool.lane_paths()

    with (
        _foreign_lane_lock_holder(lane_lock_path(lane0), 3517) as child0,
        _foreign_lane_lock_holder(lane_lock_path(lane1), 3518) as child1,
    ):
        _, warm = await git_ops.acquire_spec_lane(head)

    assert warm is False
    [record] = stores.pending(ColdFallbackSite.SPEC_LANE, ShortfallReason.SEED_LANE_LOCK_TIMEOUT)
    for fact in (
        f'pid {child0.pid}', f'pid {child1.pid}', 'sleep 3517', 'sleep 3518', '_spec-0', '_spec-1',
    ):
        assert fact in record.detail
    assert [pool.state(lane0), pool.state(lane1)] == [LaneState.FREE, LaneState.FREE]
    assert stores.pending(ColdFallbackSite.SPEC_LANE, ShortfallReason.SEED_FAILED) == []
    assert stores.pending(ColdFallbackSite.SPEC_LANE, ShortfallReason.POOL_EXHAUSTED) == []


@pytest.mark.asyncio
async def test_a_timeout_then_another_fault_files_only_the_second_fault(
    tmp_path: Path, caplog: pytest.LogCaptureFixture,
) -> None:
    git_ops, stores, head = await _staged_spec_git_ops(
        tmp_path, size=2, lock_wait=_HALF_SECOND, seed_script=_SPEC_1_SEED_FAULT_SCRIPT,
    )
    pool = _spec_pool(git_ops)
    held, faulty = pool.lane_paths()

    with (
        _foreign_lane_lock_holder(lane_lock_path(held), 3517) as child,
        caplog.at_level(logging.WARNING, logger='orchestrator'),
    ):
        _, warm = await git_ops.acquire_spec_lane(head)

    assert warm is False
    assert len(stores.pending(ColdFallbackSite.SPEC_LANE, ShortfallReason.SEED_FAILED)) == 1
    assert stores.pending(
        ColdFallbackSite.SPEC_LANE, ShortfallReason.SEED_LANE_LOCK_TIMEOUT,
    ) == []
    [event] = stores.events()
    assert event['wanted_lane'] == faulty.name
    assert any(
        '_spec-0' in message and f'pid {child.pid}' in message
        for message in _warnings(caplog)
    )
    assert [pool.state(held), pool.state(faulty)] == [LaneState.FREE, LaneState.FREE]


@pytest.mark.asyncio
async def test_an_interrupt_on_the_second_lane_frees_both(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    git_ops, _, head = await _staged_spec_git_ops(
        tmp_path, size=2, lock_wait=_HALF_SECOND, seed_script=BLOCKING_TARGET_MODE_SEED_SCRIPT,
    )
    pool = _spec_pool(git_ops)
    lane0, lane1 = pool.lane_paths()
    block = arm_seed_block(monkeypatch, tmp_path / 'seed-block')

    try:
        with _foreign_lane_lock_holder(lane_lock_path(lane0), 3517):
            task = asyncio.ensure_future(git_ops.acquire_spec_lane(head))
            started = asyncio.ensure_future(block.wait_started())
            await asyncio.wait({task, started}, return_when=asyncio.FIRST_COMPLETED)
            if task.done():
                started.cancel()
                pytest.fail('the second FREE lane was never tried')
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task

        assert [pool.state(lane0), pool.state(lane1)] == [LaneState.FREE, LaneState.FREE]
    finally:
        block.disarm()


@pytest.mark.asyncio
async def test_the_last_free_lane_waits_for_its_holder_and_comes_back_warm(
    tmp_path: Path,
) -> None:
    git_ops, stores, head = await _staged_spec_git_ops(
        tmp_path, size=1, lock_wait=_WAIT_ONLY_ON_THE_LAST_LANE,
    )
    pool = _spec_pool(git_ops)
    [lane] = pool.lane_paths()

    with _foreign_lane_lock_holder(lane_lock_path(lane), 3517) as child:
        acquire = asyncio.ensure_future(git_ops.acquire_spec_lane(head))
        inode = _lock_inode(lane)
        await poll_responsive(
            lambda: acquire.done() or a_child_flock_waits_on(os.getpid(), inode),
            label='a seed queued on the only lane lock',
        )
        assert not acquire.done(), (
            f'the last FREE lane must be waited on, not given up: got {acquire.result()!r}'
        )
        child.kill()
        acquired = await wait_responsive(acquire, label='the acquire after the holder let go')

    assert acquired == (lane, True)
    assert pool.state(lane) is LaneState.ASSIGNED
    assert stores.all_pending() == []
    assert stores.events() == []


@pytest.mark.asyncio
async def test_a_held_lane_with_a_free_alternative_is_not_waited_on(tmp_path: Path) -> None:
    git_ops, stores, head = await _staged_spec_git_ops(
        tmp_path, size=2, lock_wait=_WAIT_ONLY_ON_THE_LAST_LANE,
    )
    pool = _spec_pool(git_ops)
    held, other = pool.lane_paths()

    with _foreign_lane_lock_holder(lane_lock_path(held), 3517):
        acquired = await wait_responsive(
            git_ops.acquire_spec_lane(head), label='an acquire with a FREE alternative',
        )

    assert acquired == (other, True)
    assert pool.state(held) is LaneState.FREE
    assert stores.all_pending() == []


@pytest.mark.asyncio
async def test_the_budget_is_one_deadline_so_the_next_lane_only_try_locks(
    tmp_path: Path,
) -> None:
    lock_wait = SpecLaneSeedLockWait(budget_secs=1.0, while_another_lane_free_secs=1.0)
    git_ops, stores, head = await _staged_spec_git_ops(tmp_path, size=2, lock_wait=lock_wait)
    pool = _spec_pool(git_ops)
    lane0, lane1 = pool.lane_paths()

    with (
        _foreign_lane_lock_holder(lane_lock_path(lane0), 3517),
        _foreign_lane_lock_holder(lane_lock_path(lane1), 3518) as holder1,
    ):
        watcher = asyncio.ensure_future(_kill_once_a_seed_queues(lane1, holder1))
        try:
            _, warm = await git_ops.acquire_spec_lane(head)
        finally:
            watcher.cancel()
            await asyncio.gather(watcher, return_exceptions=True)

    assert warm is False, 'a spent budget must try-lock the next lane, never queue on it'
    [record] = stores.pending(ColdFallbackSite.SPEC_LANE, ShortfallReason.SEED_LANE_LOCK_TIMEOUT)
    assert '_spec-0' in record.detail
    assert '_spec-1' in record.detail
    assert [pool.state(lane0), pool.state(lane1)] == [LaneState.FREE, LaneState.FREE]
