"""A seed lane-lock timeout on a ``_spec-`` lane names the kernel holder and tries another FREE lane (task 13115).

Real git, a real seed script and a genuinely foreign holder: a ``flock(1)``
subprocess in its own session holds ``<lane>.lock`` while the acquire's
bounded seed wait, shortened to half a second, expires.
"""

from __future__ import annotations

import logging
import subprocess
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path

import pytest
from _cold_fallback_fixtures import ReportedStores, bound_reporter
from _seed_script_stubs import (
    CURRENT_LOCKING_SEED_SCRIPT,
    commit_seed_script,
    make_seed_test_repo,
    warm_pool_git_config,
)

from orchestrator import git_ops as git_ops_module
from orchestrator.cold_fallback import ColdFallbackSite, ShortfallReason
from orchestrator.git_ops import GitOps, _run
from orchestrator.verify_cancel import lane_lock_path
from orchestrator.warm_lane_pool import LaneState, WarmLanePool

pytestmark = pytest.mark.medium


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
        child.wait(timeout=10)
        if child.stdout is not None:
            child.stdout.close()


async def _head(repo: Path) -> str:
    _, sha, _ = await _run(['git', 'rev-parse', 'HEAD'], cwd=repo)
    return sha.strip()


@pytest.fixture
def short_seed_lock_wait(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(git_ops_module, '_SEED_WARM_LANE_LOCK_WAIT_SECS', 0.5)


async def _staged_spec_git_ops(tmp_path: Path, *, size: int) -> tuple[GitOps, ReportedStores, str]:
    repo = make_seed_test_repo(tmp_path)
    await commit_seed_script(repo, CURRENT_LOCKING_SEED_SCRIPT)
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
