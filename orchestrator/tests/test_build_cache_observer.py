"""Tests for orchestrator.build_cache_observer: the observation row and the
degraded-cache alarm of plans/canonical-build-path-shared-cache-prd.md C10
(boundary rows 22's row, 23 and 24), and the process-wide sink both verify
call sites reach it through.
"""

from __future__ import annotations

import collections.abc
import json
import logging
import sys
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest
from escalation.categories import EscalationCategory
from escalation.models import Escalation
from escalation.queue import EscalationQueue
from shared.project_layout import verify_logs_dir
from shared.testing_own_time import run_on_own_time

from orchestrator.build_cache_facts import (
    BuildCacheFacts,
    BuildMode,
    CacheBackend,
    CachePolicy,
    CacheReason,
)
from orchestrator.build_cache_observer import (
    DEGRADED_SENTINEL_PREFIX,
    OBSERVATIONS_FILENAME,
    BuildCacheObserver,
    VerifyOrigin,
    bind_process_observer,
    bound_process_observer,
    observe_verify,
    unbind_process_observer,
)

REPO = Path(__file__).resolve().parents[2]
IN_SERVICE_CHECK = REPO / 'scripts' / 'deploy' / 'check_build_cache_in_service.py'
_IN_SERVICE_CHECK_OWN_TIME_BUDGET_SECS = 60.0
NOW = datetime(2026, 12, 17, 10, 0, 0, tzinfo=UTC)
LAPTOP_SENTINEL = f'{DEGRADED_SENTINEL_PREFIX}laptop'
ROLE = 'orchestrator-build-cache-monitor'


def facts(
    mode: BuildMode, reason: CacheReason, backend: CacheBackend, policy: CachePolicy = CachePolicy.SHARED,
    *, expect_canon: bool = False,
) -> BuildCacheFacts:
    return BuildCacheFacts(
        mode=mode, backend=backend, policy=policy, reason=reason, hits=10, misses=2, write_errors=0,
        uncached_machine_flags=0, detached_server=0, wall_secs=1.5, cpu_secs=4.0, expect_canon=expect_canon,
    )


SHARED_OK = facts(BuildMode.CANON, CacheReason.NONE, CacheBackend.SHARED)
FALLBACK = facts(BuildMode.CANON, CacheReason.STORE_UNREACHABLE, CacheBackend.LOCAL_FALLBACK)
REAL_PATH = facts(BuildMode.REAL_PATH, CacheReason.NONE, CacheBackend.NONE)
REAL_PATH_EXPECTED = facts(BuildMode.REAL_PATH, CacheReason.NONE, CacheBackend.NONE, expect_canon=True)
READ_ONLY = facts(BuildMode.CANON, CacheReason.READ_ONLY_SERVER, CacheBackend.SHARED)
INCREMENTAL_OK = facts(BuildMode.CANON, CacheReason.NONE, CacheBackend.NONE, CachePolicy.INCREMENTAL)


def task_on(host: str | None, task_id: str = '7') -> VerifyOrigin:
    return VerifyOrigin(host=host, role='task', task_id=task_id, merge_commit=None)


LAPTOP_TASK = task_on('laptop')


@pytest.fixture(autouse=True)
def _no_process_observer() -> collections.abc.Iterator[None]:
    unbind_process_observer()
    yield
    unbind_process_observer()


@pytest.fixture
def queue(tmp_path: Path) -> EscalationQueue:
    return EscalationQueue(tmp_path / 'escalations')


@pytest.fixture
def observer(tmp_path: Path, queue: EscalationQueue) -> BuildCacheObserver:
    built = BuildCacheObserver(project_root=tmp_path, clock=lambda: NOW, local_host='ws')
    built.bind_queue(escalation_queue=queue, event_store=None, filing_claimant_run_id=None)
    return built


def observations(root: Path) -> Path:
    return verify_logs_dir(root) / OBSERVATIONS_FILENAME


def rows(root: Path) -> list[dict[str, object]]:
    return [json.loads(line) for line in observations(root).read_text().splitlines()]


def pending(queue: EscalationQueue, sentinel: str = LAPTOP_SENTINEL) -> list[Escalation]:
    return queue.get_by_task(sentinel, status='pending')


async def observe_all(observer: BuildCacheObserver, *results: BuildCacheFacts | None,
                      origin: VerifyOrigin = LAPTOP_TASK) -> None:
    for result in results:
        await observer.observe(result, origin)


def test_the_observation_file_is_the_one_the_in_service_check_reads() -> None:
    assert OBSERVATIONS_FILENAME == 'build-cache-observations.jsonl'


class TestRows:
    @pytest.mark.asyncio
    async def test_no_facts_write_no_row_and_file_nothing(
        self, tmp_path: Path, observer: BuildCacheObserver, queue: EscalationQueue,
    ) -> None:
        await observe_all(observer, None, None)

        assert not observations(tmp_path).exists()
        assert queue.get_pending() == []

    @pytest.mark.asyncio
    async def test_a_task_observation_writes_one_row(self, tmp_path: Path, observer: BuildCacheObserver) -> None:
        await observer.observe(SHARED_OK, LAPTOP_TASK)

        [row] = rows(tmp_path)
        assert set(row) == {'time', 'host', 'role', 'task_id', 'build_cache'}
        stamp = datetime.fromisoformat(str(row['time']))
        assert stamp.tzinfo is not None
        assert stamp == NOW
        assert row['host'] == 'laptop'
        assert row['role'] == 'task'
        assert row['task_id'] == '7'
        assert row['build_cache'] == SHARED_OK.to_wire()

    @pytest.mark.asyncio
    async def test_a_merge_observation_names_its_merge_commit(
        self, tmp_path: Path, observer: BuildCacheObserver,
    ) -> None:
        origin = VerifyOrigin(host='laptop', role='merge', task_id='7', merge_commit='abc123')

        await observer.observe(SHARED_OK, origin)

        [row] = rows(tmp_path)
        assert row['role'] == 'merge'
        assert row['merge_commit'] == 'abc123'
        assert row['task_id'] == '7'

    @pytest.mark.asyncio
    async def test_no_host_is_the_observing_host(self, tmp_path: Path, observer: BuildCacheObserver) -> None:
        await observer.observe(SHARED_OK, task_on(None))

        [row] = rows(tmp_path)
        assert row['host'] == 'ws'

    @pytest.mark.asyncio
    async def test_rows_append_in_order(self, tmp_path: Path, observer: BuildCacheObserver) -> None:
        await observe_all(observer, SHARED_OK, FALLBACK)

        assert [row['build_cache'] for row in rows(tmp_path)] == [SHARED_OK.to_wire(), FALLBACK.to_wire()]

    @pytest.mark.medium
    @pytest.mark.asyncio
    async def test_the_in_service_check_reads_the_rows(self, tmp_path: Path, observer: BuildCacheObserver) -> None:
        def check() -> int:
            return run_on_own_time(
                [sys.executable, str(IN_SERVICE_CHECK), '--observations', str(observations(tmp_path)),
                 '--host', 'laptop', '--since', (NOW - timedelta(hours=1)).isoformat(), '--min-runs', '2'],
                budget=_IN_SERVICE_CHECK_OWN_TIME_BUDGET_SECS,
            ).returncode

        await observe_all(observer, SHARED_OK, SHARED_OK)
        assert check() == 0

        await observer.observe(FALLBACK, LAPTOP_TASK)
        assert check() == 1


class TestAlarm:
    @pytest.mark.asyncio
    async def test_boundary_row_23_in_order(self, observer: BuildCacheObserver, queue: EscalationQueue) -> None:
        await observe_all(observer, FALLBACK, FALLBACK)
        [l1] = pending(queue)
        assert l1.level == 1
        assert l1.category == EscalationCategory.INFRA_ISSUE
        assert l1.agent_role == ROLE

        await observe_all(observer, FALLBACK)
        assert [r.id for r in pending(queue)] == [l1.id]

        await observe_all(observer, SHARED_OK)
        assert pending(queue) == []

        await observe_all(observer, FALLBACK, FALLBACK)
        [refiled] = pending(queue)
        assert refiled.id != l1.id

        await observe_all(observer, *[FALLBACK] * 8)
        [l2] = pending(queue)
        assert l2.level == 2
        superseded = queue.get(refiled.id)
        assert superseded is not None
        assert superseded.resolution is not None
        assert l2.id in superseded.resolution

    @pytest.mark.asyncio
    async def test_neutral_results_neither_extend_nor_reset_a_streak(
        self, observer: BuildCacheObserver, queue: EscalationQueue,
    ) -> None:
        await observe_all(observer, FALLBACK, None, REAL_PATH)
        assert pending(queue) == []

        await observe_all(observer, FALLBACK)
        [l1] = pending(queue)

        await observe_all(observer, REAL_PATH, None)
        assert [r.id for r in pending(queue)] == [l1.id]

    @pytest.mark.parametrize('degraded', [REAL_PATH_EXPECTED, READ_ONLY], ids=['real_path+expect_canon', 'read_only'])
    @pytest.mark.asyncio
    async def test_degraded_twice_files_an_l1(
        self, observer: BuildCacheObserver, queue: EscalationQueue, degraded: BuildCacheFacts,
    ) -> None:
        await observe_all(observer, degraded, degraded)

        [l1] = pending(queue)
        assert l1.level == 1

    @pytest.mark.asyncio
    async def test_no_cache_under_the_incremental_policy_clears(
        self, observer: BuildCacheObserver, queue: EscalationQueue,
    ) -> None:
        await observe_all(observer, FALLBACK, FALLBACK)
        assert len(pending(queue)) == 1

        await observe_all(observer, INCREMENTAL_OK)

        assert pending(queue) == []

    @pytest.mark.asyncio
    async def test_hosts_are_independent(self, observer: BuildCacheObserver, queue: EscalationQueue) -> None:
        await observer.observe(FALLBACK, task_on('laptop'))
        await observer.observe(FALLBACK, task_on(None))
        await observer.observe(SHARED_OK, task_on('laptop'))
        await observer.observe(FALLBACK, task_on(None))

        assert pending(queue) == []
        [ws_l1] = pending(queue, f'{DEGRADED_SENTINEL_PREFIX}ws')
        assert ws_l1.level == 1

    @pytest.mark.asyncio
    async def test_the_alarm_names_the_results(self, observer: BuildCacheObserver, queue: EscalationQueue) -> None:
        await observe_all(observer, FALLBACK, FALLBACK)

        [l1] = pending(queue)
        assert 'laptop' in l1.summary
        assert 'local_fallback' in l1.detail
        assert 'store_unreachable' in l1.detail
        assert 'task 7' in l1.detail


@pytest.mark.asyncio
async def test_an_unwritable_log_still_feeds_the_alarm(
    tmp_path: Path, observer: BuildCacheObserver, queue: EscalationQueue, caplog: pytest.LogCaptureFixture,
) -> None:
    observations(tmp_path).mkdir(parents=True)

    with caplog.at_level(logging.WARNING, logger='orchestrator.build_cache_observer'):
        await observe_all(observer, FALLBACK, FALLBACK)

    assert len(pending(queue)) == 1
    assert any(r.levelno == logging.WARNING for r in caplog.records)


class TestProcessSink:
    @pytest.mark.asyncio
    async def test_nothing_bound_writes_nothing(self, tmp_path: Path) -> None:
        await observe_verify(SHARED_OK, LAPTOP_TASK)

        assert not observations(tmp_path).exists()

    @pytest.mark.asyncio
    async def test_a_bound_observer_is_reached_and_unbound_after_the_block(self, tmp_path: Path) -> None:
        observer = BuildCacheObserver(project_root=tmp_path, clock=lambda: NOW, local_host='ws')

        with bound_process_observer(observer):
            await observe_verify(SHARED_OK, LAPTOP_TASK)
        await observe_verify(SHARED_OK, LAPTOP_TASK)

        assert len(rows(tmp_path)) == 1

    @pytest.mark.asyncio
    async def test_the_block_restores_the_previous_binding(self, tmp_path: Path) -> None:
        outer = BuildCacheObserver(project_root=tmp_path / 'outer', clock=lambda: NOW, local_host='ws')
        inner = BuildCacheObserver(project_root=tmp_path / 'inner', clock=lambda: NOW, local_host='ws')
        bind_process_observer(outer)

        with bound_process_observer(inner):
            await observe_verify(SHARED_OK, LAPTOP_TASK)
        await observe_verify(SHARED_OK, LAPTOP_TASK)

        assert len(rows(tmp_path / 'inner')) == 1
        assert len(rows(tmp_path / 'outer')) == 1

    @pytest.mark.asyncio
    async def test_unbind_clears_a_binding(self, tmp_path: Path) -> None:
        bind_process_observer(BuildCacheObserver(project_root=tmp_path, clock=lambda: NOW, local_host='ws'))
        unbind_process_observer()

        await observe_verify(SHARED_OK, LAPTOP_TASK)

        assert not observations(tmp_path).exists()
