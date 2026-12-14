"""A seed lane-lock timeout on a ``_spec-`` lane names the kernel holder and tries another FREE lane (task 13115).

Real git, a real seed script and a genuinely foreign holder: a ``flock(1)``
subprocess in its own session holds ``<lane>.lock`` while the acquire's
bounded seed wait, shortened to half a second, expires.
"""

from __future__ import annotations

import asyncio
import logging
import subprocess
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path

import pytest
from _cold_fallback_fixtures import ReportedStores, bound_reporter
from _seed_script_stubs import (
    BLOCKING_TARGET_MODE_SEED_SCRIPT,
    CURRENT_LOCKING_SEED_SCRIPT,
    arm_seed_block,
    commit_seed_script,
    make_seed_test_repo,
    warm_pool_git_config,
)
from shared.testing_own_time import exited_unreaped, wait_on_own_time

from orchestrator import git_ops as git_ops_module
from orchestrator.cold_fallback import ColdFallbackSite, ShortfallReason
from orchestrator.git_ops import GitOps, _run
from orchestrator.verify_cancel import lane_lock_path
from orchestrator.warm_lane_pool import LaneState, WarmLanePool

pytestmark = [
    pytest.mark.medium,
    pytest.mark.timing(reason='the seed lane-lock bounded wait expiring is the behaviour under test'),
]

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


@pytest.fixture
def short_seed_lock_wait(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(git_ops_module, '_SEED_WARM_LANE_LOCK_WAIT_SECS', 0.5)


async def _staged_spec_git_ops(
    tmp_path: Path, *, size: int, seed_script: str = CURRENT_LOCKING_SEED_SCRIPT,
) -> tuple[GitOps, ReportedStores, str]:
    repo = make_seed_test_repo(tmp_path)
    await commit_seed_script(repo, seed_script)
    stores = bound_reporter(tmp_path / 'stores')
    git_ops = GitOps(
        warm_pool_git_config(), repo,
        merge_spec_warm_lane_pool_size=size, cold_fallbacks=stores.reporter,
    )
    return git_ops, stores, await _head(repo)


def _spec_pool(git_ops: GitOps) -> WarmLanePool:
    pool = git_ops.spec_warm_lane_pool
    assert pool is not None
    return pool


def _warnings(caplog: pytest.LogCaptureFixture) -> list[str]:
    return [r.getMessage() for r in caplog.records if r.levelno == logging.WARNING]


@pytest.mark.asyncio
@pytest.mark.usefixtures('short_seed_lock_wait')
async def test_a_held_lane_lock_builds_cold_and_the_record_names_the_holder(
    tmp_path: Path, caplog: pytest.LogCaptureFixture,
) -> None:
    git_ops, stores, head = await _staged_spec_git_ops(tmp_path, size=1)
    pool = _spec_pool(git_ops)
    [lane] = pool.lane_paths()

    with (
        _foreign_lane_lock_holder(lane_lock_path(lane), 3517) as child,
        caplog.at_level(logging.WARNING, logger='orchestrator'),
    ):
        _, warm = await git_ops.acquire_spec_lane(head)

    assert warm is False
    [record] = stores.pending(ColdFallbackSite.SPEC_LANE, ShortfallReason.SEED_LANE_LOCK_TIMEOUT)
    for fact in (f'pid {child.pid}', 'sleep 3517', '_spec-0'):
        assert fact in record.detail
    [event] = stores.events()
    assert f'pid {child.pid}' in event['detail']
    assert 'sleep 3517' in event['detail']
    assert any(
        f'pid {child.pid}' in message and 'sleep 3517' in message
        for message in _warnings(caplog)
    )
    assert pool.state(lane) is LaneState.FREE


@pytest.mark.asyncio
@pytest.mark.usefixtures('short_seed_lock_wait')
async def test_a_held_lane_lock_falls_over_to_the_other_free_lane_warm(
    tmp_path: Path, caplog: pytest.LogCaptureFixture,
) -> None:
    git_ops, stores, head = await _staged_spec_git_ops(tmp_path, size=2)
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
@pytest.mark.usefixtures('short_seed_lock_wait')
async def test_every_free_lane_held_builds_cold_and_the_record_names_each_holder(
    tmp_path: Path,
) -> None:
    git_ops, stores, head = await _staged_spec_git_ops(tmp_path, size=2)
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
@pytest.mark.usefixtures('short_seed_lock_wait')
async def test_a_timeout_then_another_fault_files_only_the_second_fault(
    tmp_path: Path, caplog: pytest.LogCaptureFixture,
) -> None:
    git_ops, stores, head = await _staged_spec_git_ops(
        tmp_path, size=2, seed_script=_SPEC_1_SEED_FAULT_SCRIPT,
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
@pytest.mark.usefixtures('short_seed_lock_wait')
async def test_an_interrupt_on_the_second_lane_frees_both(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    git_ops, _, head = await _staged_spec_git_ops(
        tmp_path, size=2, seed_script=BLOCKING_TARGET_MODE_SEED_SCRIPT,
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
