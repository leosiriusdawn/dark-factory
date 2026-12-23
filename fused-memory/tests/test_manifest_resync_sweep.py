"""The periodic capability-manifest re-sync sweep: its config, its starter, and its blob memory.

ManifestResyncSweeper runs one re-sync pass per project root and remembers,
per sidecar, the blob sha of its last CLEAN pass, so an unchanged sidecar
costs nothing. Driven through the hermetic task stack against a real repo on
main, with the PRD-family arrange of _manifest_resync_fixtures.py (task 5489).
"""

from __future__ import annotations

import asyncio
import logging
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock

import pytest
from _fm_git_repos import _init_git_repo, git_stdout
from _hermetic_task_stack import HermeticTaskStack, hermetic_task_stack
from _manifest_resync_fixtures import (
    FIRST,
    SECOND,
    check_names,
    commit_all,
    sidecar_rel,
    stamped_producer,
    task_metadata,
    write_prd_family,
)
from pydantic import ValidationError
from shared.capability_manifest import ManifestDiscoveryUnavailable

from fused_memory.config.schema import FusedMemoryConfig, ManifestResyncConfig
from fused_memory.server.background_loops import start_manifest_resync_sweep
from fused_memory.server.manifest_resync import ManifestResyncSweeper, ResyncReport, resync_sidecars
from fused_memory.utils.per_root_sweep import run_per_root_sweep

pytestmark = [pytest.mark.medium]

_FOO = sidecar_rel('foo')
_BAR = sidecar_rel('bar')


def test_config_defaults_on_hourly() -> None:
    config = FusedMemoryConfig()
    assert isinstance(config.manifest_resync, ManifestResyncConfig)
    assert config.manifest_resync.enabled is True
    assert config.manifest_resync.interval_seconds == 3600.0


def test_a_zero_interval_is_refused() -> None:
    with pytest.raises(ValidationError):
        ManifestResyncConfig(interval_seconds=0)


def test_a_disabled_sweep_starts_nothing() -> None:
    config = FusedMemoryConfig()
    config.manifest_resync.enabled = False
    assert start_manifest_resync_sweep(config, AsyncMock(), ['/nowhere']) is None


class _CountingResync:
    """The resync callable, recording the sidecar set and arguments of every call."""

    def __init__(self) -> None:
        self.calls: list[dict[str, Any]] = []

    async def __call__(self, **kwargs: Any):
        self.calls.append(kwargs)
        return await resync_sidecars(**kwargs)

    def sidecar_sets(self) -> list[list[str]]:
        return [sorted(call['sidecar_paths']) for call in self.calls]

    def nonempty_since(self, start: int) -> list[list[str]]:
        return [s for s in self.sidecar_sets()[start:] if s]


@pytest.fixture
def main_repo(tmp_path: Path) -> Path:
    main = tmp_path / 'main'
    main.mkdir()
    _init_git_repo(main)
    return main


def _sweeper(stack: HermeticTaskStack) -> tuple[ManifestResyncSweeper, _CountingResync]:
    counting = _CountingResync()
    return ManifestResyncSweeper(stack.interceptor, resync=counting), counting


@pytest.mark.asyncio
async def test_only_sidecars_whose_blob_changed_are_swept_again(main_repo: Path) -> None:
    async with hermetic_task_stack(main_repo) as stack:
        foo_id = await stamped_producer(stack, main_repo, 'foo', [FIRST])
        await stamped_producer(stack, main_repo, 'bar', [FIRST])
        sweeper, counting = _sweeper(stack)

        await sweeper.sweep_root(str(main_repo))
        assert counting.sidecar_sets() == [[_BAR, _FOO]]
        assert counting.calls[0]['dry_run'] is False
        assert counting.calls[0]['agent_id'] == 'fused-memory-manifest-resync'

        await sweeper.sweep_root(str(main_repo))
        assert counting.nonempty_since(1) == []

        write_prd_family(main_repo, 'foo', [('alpha', foo_id, [FIRST, SECOND])])
        commit_all(main_repo, 'append to foo')
        seen = len(counting.calls)
        await sweeper.sweep_root(str(main_repo))

        assert counting.nonempty_since(seen) == [[_FOO]]
        assert check_names(await task_metadata(stack, main_repo, foo_id)) == ['first_cap', 'second_cap']


@pytest.mark.asyncio
async def test_a_rejected_write_is_retried_on_the_next_pass(main_repo: Path, monkeypatch) -> None:
    async with hermetic_task_stack(main_repo) as stack:
        task_id = await stamped_producer(stack, main_repo, 'foo', [FIRST])
        write_prd_family(main_repo, 'foo', [('alpha', task_id, [FIRST, SECOND])])
        commit_all(main_repo, 'append to foo')
        sweeper, counting = _sweeper(stack)
        real_update = stack.interceptor.update_task
        monkeypatch.setattr(
            stack.interceptor, 'update_task',
            AsyncMock(return_value={'error': 'backlog exceeded', 'error_type': 'ReconciliationBacklogExceeded'}),
        )

        await sweeper.sweep_root(str(main_repo))
        monkeypatch.setattr(stack.interceptor, 'update_task', real_update)
        await sweeper.sweep_root(str(main_repo))
        await sweeper.sweep_root(str(main_repo))

        assert counting.nonempty_since(0) == [[_FOO], [_FOO]]
        assert check_names(await task_metadata(stack, main_repo, task_id)) == ['first_cap', 'second_cap']


@pytest.mark.asyncio
async def test_a_sidecar_that_fails_to_load_is_retried(main_repo: Path) -> None:
    async with hermetic_task_stack(main_repo) as stack:
        bad = main_repo / sidecar_rel('bad')
        bad.parent.mkdir(parents=True, exist_ok=True)
        bad.write_text('schema_version: 2\ntasks: []\n', encoding='utf-8')
        commit_all(main_repo, 'an invalid sidecar')
        sweeper, counting = _sweeper(stack)

        await sweeper.sweep_root(str(main_repo))
        await sweeper.sweep_root(str(main_repo))

        assert counting.nonempty_since(0) == [[sidecar_rel('bad')], [sidecar_rel('bad')]]


async def _diverged(stack: HermeticTaskStack, main: Path, tmp_path: Path) -> str:
    task_id = await stamped_producer(stack, main, 'foo', [FIRST])
    updated = await stack.call('update_task', {
        'id': task_id, 'project_root': str(main),
        'metadata': {'delivered_checks': [{
            'name': 'first_cap', 'kind': 'grep', 'pattern': 'RepairedFutureSymbol',
            'expect': 'present', 'paths': ['seed.txt'],
        }]}, 'metadata_mode': 'merge',
    })
    assert 'error' not in updated, updated
    write_prd_family(main, 'foo', [('alpha', task_id, [FIRST, SECOND])])
    commit_all(main, 'append to foo')
    return 'diverged'


async def _terminal(stack: HermeticTaskStack, main: Path, tmp_path: Path) -> str:
    task_id = await stamped_producer(stack, main, 'foo', [FIRST])
    cancelled = await stack.call('set_task_status', {
        'id': task_id, 'status': 'cancelled', 'project_root': str(main),
        'cancel_reason': {'kind': 'moot', 'note': 'superseded in a test'},
    })
    assert 'error' not in cancelled, cancelled
    write_prd_family(main, 'foo', [('alpha', task_id, [FIRST, SECOND])])
    commit_all(main, 'append to foo')
    return 'fast_forward'


async def _awaiting_landing(stack: HermeticTaskStack, main: Path, tmp_path: Path) -> str:
    task_id = await stamped_producer(stack, main, 'foo', [FIRST])
    wt = tmp_path / 'wt'
    git_stdout(main, 'worktree', 'add', '-q', '-b', 'prd/foo-amend', str(wt))
    write_prd_family(wt, 'foo', [('alpha', task_id, [FIRST, SECOND])])
    commit_all(wt, 'amend foo in the decompose worktree')
    restamped = await stack.call('commit_planning', {
        'project_root': str(main), 'task_ids': task_id, 'manifest_root': str(wt),
    })
    assert 'manifest_stamping_action_required' not in restamped, restamped
    return 'awaiting_landing'


async def _missing_task(stack: HermeticTaskStack, main: Path, tmp_path: Path) -> None:
    write_prd_family(main, 'foo', [('alpha', 999999, [FIRST])])
    commit_all(main, 'bind a task that does not exist')


@pytest.mark.asyncio
@pytest.mark.parametrize('arrange', [_diverged, _terminal, _awaiting_landing, _missing_task])
async def test_a_report_only_entry_is_remembered_as_clean(tmp_path: Path, main_repo: Path, arrange) -> None:
    async with hermetic_task_stack(main_repo) as stack:
        kind = await arrange(stack, main_repo, tmp_path)
        counting = _CountingResync()
        reports: list[ResyncReport] = []

        async def recording(**kwargs: Any) -> ResyncReport:
            reports.append(await counting(**kwargs))
            return reports[-1]

        sweeper = ManifestResyncSweeper(stack.interceptor, resync=recording)
        await sweeper.sweep_root(str(main_repo))
        await sweeper.sweep_root(str(main_repo))

        assert counting.nonempty_since(0) == [[_FOO]]
        assert reports
        [entry] = reports[-1].to_dict()['sidecars'][0]['entries']
        assert entry['kind'] == kind
        assert entry['written'] is False


class _OnePass:
    """An injected sleep that ends the loop after one round, so no wall clock runs."""

    async def __call__(self, seconds: float) -> None:
        raise asyncio.CancelledError


@pytest.mark.asyncio
async def test_a_root_git_cannot_list_raises_and_the_other_roots_are_still_swept(
    tmp_path: Path, main_repo: Path, caplog: pytest.LogCaptureFixture,
) -> None:
    not_a_repo = tmp_path / 'not-a-repo'
    not_a_repo.mkdir()
    async with hermetic_task_stack(main_repo) as stack:
        await stamped_producer(stack, main_repo, 'foo', [FIRST])
        sweeper, counting = _sweeper(stack)

        with pytest.raises(ManifestDiscoveryUnavailable):
            await sweeper.sweep_root(str(not_a_repo))

        log = logging.getLogger('fused_memory.server.background_loops')
        caplog.set_level(logging.ERROR, logger=log.name)
        with pytest.raises(asyncio.CancelledError):
            await run_per_root_sweep(
                sweeper.sweep_root, [str(not_a_repo), str(main_repo)], interval_secs=1.0,
                log=log, failure_label='manifest_resync_sweep_failed', sleep=_OnePass(),
            )

        [failure] = [r for r in caplog.records if r.levelno == logging.ERROR]
        assert failure.getMessage() == f'manifest_resync_sweep_failed: project_root={not_a_repo}'
        assert counting.nonempty_since(0) == [[_FOO]]
