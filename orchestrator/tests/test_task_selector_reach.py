"""The task-role selector's reachability dimension: the reverse-import index and its store (task 8396)."""
from __future__ import annotations

import asyncio
import logging
import subprocess
import sys
import threading
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest
from _git_fixtures import RepoSeed, seed_repo
from _orch_helpers import git_env_with_ceiling

from orchestrator.background_service import BackgroundService, BackoffPolicy
from orchestrator.config import OrchestratorConfig
from orchestrator.merge_test_schedule.git_reads import GitCli
from orchestrator.task_selector_config import TaskTestSelectorConfig
from orchestrator.task_selector_reach import (
    INDEX_CHECK_INTERVAL_SECS,
    INDEX_NICENESS,
    INDEX_SERVICE_NAME,
    IndexTickStatus,
    ReachIndex,
    ReachIndexError,
    TaskSelectorIndexer,
    build_reach_index,
    index_command,
    index_dir,
    latest_index,
    prune,
    task_selector_index_service,
    write_index,
)
from orchestrator.verify_cache.graph_parts import PartStore
from orchestrator.verify_selection import SelectorMode

pytestmark = pytest.mark.medium

_NOW = datetime(2026, 12, 26, 3, 0, tzinfo=UTC)

_FILES = {
    'pkg/__init__.py': '',
    'pkg/core.py': 'X = 1\n',
    'pkg/mid.py': 'from pkg import core\n',
    'pkg/sub/__init__.py': '',
    'pkg/sub/leaf.py': 'Y = 2\n',
    'helper.py': 'Z = 3\n',
    'tests/test_transitive.py': 'from pkg import mid\n\n\ndef test_it():\n    assert mid\n',
    'tests/test_guarded.py': (
        'from typing import TYPE_CHECKING\n\nif TYPE_CHECKING:\n    from pkg import core\n\n\n'
        'def test_it():\n    pass\n'
    ),
    'tests/test_local.py': 'def test_it():\n    from pkg import core\n    assert core.X\n',
    'tests/test_local_guarded.py': (
        'from typing import TYPE_CHECKING\n\n\ndef test_it():\n    if TYPE_CHECKING:\n'
        '        from pkg import core\n    assert True\n'
    ),
    'tests/test_subpackage.py': 'from pkg.sub import leaf\n\n\ndef test_it():\n    assert leaf.Y\n',
    'tests/sub/conftest.py': 'import helper\n',
    'tests/sub/test_one.py': 'def test_it():\n    pass\n',
    'tests/sub/deeper/test_two.py': 'def test_it():\n    pass\n',
    'tests/test_outside.py': 'def test_it():\n    pass\n',
    'tests/fixture_data.py': 'from pkg import core\n',
    'README.md': '# fixture\n',
}

_COLLECTABLE = frozenset({
    'tests/test_transitive.py', 'tests/test_guarded.py', 'tests/test_local.py', 'tests/test_local_guarded.py',
    'tests/test_subpackage.py', 'tests/sub/test_one.py', 'tests/sub/deeper/test_two.py', 'tests/test_outside.py',
})


@pytest.fixture(scope='module')
def built(tmp_path_factory: pytest.TempPathFactory) -> ReachIndex:
    root = tmp_path_factory.mktemp('reach')
    repo = seed_repo(root / 'repo', RepoSeed(files=tuple(_FILES.items()), message='seed'))
    head = subprocess.run(
        ['git', 'rev-parse', 'HEAD'], cwd=repo, env=git_env_with_ceiling(repo), check=True, capture_output=True, text=True,
    ).stdout.strip()
    return build_reach_index(GitCli(repo), head, PartStore(root / 'parts.db'), _NOW)


class TestBuild:
    def test_the_index_records_its_commit_and_build_time(self, built):
        assert len(built.commit) == 40
        assert built.built_at == _NOW

    def test_the_index_holds_every_python_file_and_only_the_collectable_tests(self, built):
        assert built.files == {path for path in _FILES if path.endswith('.py')}
        assert built.tests == _COLLECTABLE


class TestReachableTests:
    def test_a_test_importing_an_importer_of_the_touched_module_is_reached(self, built):
        assert 'tests/test_transitive.py' in built.reachable_tests(['pkg/core.py'])

    def test_an_import_only_under_type_checking_does_not_reach(self, built):
        assert 'tests/test_guarded.py' not in built.reachable_tests(['pkg/core.py'])

    def test_a_function_local_import_reaches(self, built):
        assert 'tests/test_local.py' in built.reachable_tests(['pkg/core.py'])

    def test_a_function_local_import_under_type_checking_does_not_reach(self, built):
        assert 'tests/test_local_guarded.py' not in built.reachable_tests(['pkg/core.py'])

    def test_only_collectable_tests_are_returned(self, built):
        reached = built.reachable_tests(['pkg/core.py'])

        assert reached == {'tests/test_transitive.py', 'tests/test_local.py'}

    def test_a_helper_a_conftest_imports_reaches_every_test_beneath_that_conftest(self, built):
        assert built.reachable_tests(['helper.py']) == {'tests/sub/test_one.py', 'tests/sub/deeper/test_two.py'}

    def test_a_touched_conftest_reaches_the_tests_beneath_it(self, built):
        assert built.reachable_tests(['tests/sub/conftest.py']) == {
            'tests/sub/test_one.py', 'tests/sub/deeper/test_two.py',
        }

    def test_a_touched_package_init_reaches_tests_importing_its_submodules(self, built):
        assert built.reachable_tests(['pkg/sub/__init__.py']) == {'tests/test_subpackage.py'}

    def test_a_touched_test_reaches_itself(self, built):
        assert built.reachable_tests(['tests/test_outside.py']) == {'tests/test_outside.py'}

    def test_a_path_absent_from_the_index_contributes_nothing(self, built):
        assert built.reachable_tests(['pkg/new_module.py', 'docs/notes.md']) == frozenset()

    def test_no_touched_paths_reach_nothing(self, built):
        assert built.reachable_tests([]) == frozenset()


def _index(commit: str, built_at: datetime) -> ReachIndex:
    return ReachIndex(
        commit=commit,
        built_at=built_at,
        tests=frozenset({'tests/test_a.py'}),
        files=frozenset({'tests/test_a.py', 'pkg/a.py'}),
        importers={'pkg/a.py': frozenset({'tests/test_a.py'})},
    )


class TestStore:
    """The store is keyed by project root; its files live under index_dir."""

    def test_the_index_directory_is_under_the_orchestrator_data_dir(self, tmp_path):
        assert index_dir(tmp_path) == tmp_path / 'data' / 'orchestrator' / 'task_selector_index'

    def test_a_written_index_reads_back_equal(self, tmp_path, built):
        write_index(tmp_path, built)

        assert latest_index(tmp_path) == built

    def test_the_latest_index_is_the_most_recently_built(self, tmp_path):
        newer = _index('b' * 40, _NOW)
        write_index(tmp_path, newer)
        write_index(tmp_path, _index('a' * 40, _NOW - timedelta(hours=1)))

        assert latest_index(tmp_path) == newer

    def test_prune_keeps_the_newest(self, tmp_path):
        for hours, commit in enumerate('abc'):
            write_index(tmp_path, _index(commit * 40, _NOW + timedelta(hours=hours)))

        removed = prune(tmp_path, keep=2)

        assert removed == 1
        assert latest_index(tmp_path) == _index('c' * 40, _NOW + timedelta(hours=2))
        assert len(list(index_dir(tmp_path).iterdir())) == 2

    def test_a_project_with_no_index_has_none(self, tmp_path):
        assert latest_index(tmp_path) is None

    def test_a_corrupt_newest_index_is_no_index_with_a_warning(self, tmp_path, caplog):
        written = write_index(tmp_path, _index('a' * 40, _NOW))
        written.write_text('{"format": 1, "commit": ')

        with caplog.at_level(logging.WARNING, logger='orchestrator.task_selector_reach'):
            assert latest_index(tmp_path) is None

        assert str(written) in caplog.text

    def test_reading_on_an_event_loop_thread_is_refused(self, tmp_path):
        async def read() -> ReachIndex | None:
            return latest_index(tmp_path)

        with pytest.raises(ReachIndexError, match='event-loop thread'):
            asyncio.run(read())


_HEAD = 'f' * 40
_REFRESH = TaskTestSelectorConfig(mode=SelectorMode.LOG, index_refresh_secs=1800)


class _Builds:
    """The build port: records each (project root, commit) and blocks while *release* is unset."""

    def __init__(self, *, fail: BaseException | None = None) -> None:
        self.calls: list[tuple[Path, str]] = []
        self.started = asyncio.Event()
        self.release = asyncio.Event()
        self.release.set()
        self._fail = fail

    async def __call__(self, project_root: Path, commit: str) -> None:
        self.calls.append((project_root, commit))
        self.started.set()
        await self.release.wait()
        if self._fail is not None:
            raise self._fail


class _Heads:
    """The main-head port: answers *head* and records the thread and ref of every read."""

    def __init__(self, head: str | None = _HEAD) -> None:
        self.head = head
        self.reads: list[tuple[Path, str, int]] = []

    def __call__(self, project_root: Path, main_ref: str) -> str | None:
        self.reads.append((project_root, main_ref, threading.get_ident()))
        return self.head


class _Clock:
    """The clock port: answers *now* until moved on."""

    def __init__(self, now: datetime = _NOW) -> None:
        self.now = now

    def __call__(self) -> datetime:
        return self.now


def _indexer(builds: _Builds, heads: _Heads | None = None, clock: _Clock | None = None) -> TaskSelectorIndexer:
    return TaskSelectorIndexer(head=heads or _Heads(), build=builds, clock=clock or _Clock())


@pytest.mark.asyncio
class TestIndexerTick:
    async def test_mode_off_reads_nothing_and_builds_nothing(self, tmp_path):
        builds, heads = _Builds(), _Heads()

        status = await _indexer(builds, heads).run_tick(
            tmp_path, TaskTestSelectorConfig(mode=SelectorMode.OFF), 'main',
        )

        assert status is IndexTickStatus.MODE_OFF
        assert (builds.calls, heads.reads) == ([], [])

    async def test_a_project_with_no_index_builds_one_at_mains_head(self, tmp_path):
        builds, heads = _Builds(), _Heads()

        status = await _indexer(builds, heads).run_tick(tmp_path, _REFRESH, 'trunk')

        assert status is IndexTickStatus.BUILT
        assert builds.calls == [(tmp_path, _HEAD)]
        assert [(root, ref) for root, ref, _thread in heads.reads] == [(tmp_path, 'trunk')]

    async def test_the_head_is_read_off_the_loop_thread(self, tmp_path):
        heads = _Heads()

        await _indexer(_Builds(), heads).run_tick(tmp_path, _REFRESH, 'main')

        assert [thread for _root, _ref, thread in heads.reads] != [threading.get_ident()]

    async def test_a_moved_head_builds_once_the_refresh_interval_has_passed(self, tmp_path):
        await asyncio.to_thread(write_index, tmp_path, _index('a' * 40, _NOW - timedelta(seconds=1800)))
        builds = _Builds()

        status = await _indexer(builds).run_tick(tmp_path, _REFRESH, 'main')

        assert status is IndexTickStatus.BUILT
        assert builds.calls == [(tmp_path, _HEAD)]

    async def test_a_moved_head_inside_the_refresh_interval_builds_nothing(self, tmp_path):
        await asyncio.to_thread(write_index, tmp_path, _index('a' * 40, _NOW - timedelta(seconds=1799)))
        builds = _Builds()

        status = await _indexer(builds).run_tick(tmp_path, _REFRESH, 'main')

        assert status is IndexTickStatus.NOT_DUE
        assert builds.calls == []

    async def test_a_head_equal_to_the_newest_index_builds_nothing(self, tmp_path):
        await asyncio.to_thread(write_index, tmp_path, _index(_HEAD, _NOW - timedelta(days=3)))
        builds = _Builds()

        status = await _indexer(builds).run_tick(tmp_path, _REFRESH, 'main')

        assert status is IndexTickStatus.CURRENT
        assert builds.calls == []

    async def test_an_unreadable_head_builds_nothing(self, tmp_path):
        builds = _Builds()

        status = await _indexer(builds, _Heads(head=None)).run_tick(tmp_path, _REFRESH, 'main')

        assert status is IndexTickStatus.NO_HEAD
        assert builds.calls == []

    async def test_concurrent_ticks_start_at_most_one_build(self, tmp_path):
        builds = _Builds()
        builds.release.clear()
        indexer = _indexer(builds)

        first = asyncio.create_task(indexer.run_tick(tmp_path, _REFRESH, 'main'))
        await builds.started.wait()
        second = await indexer.run_tick(tmp_path, _REFRESH, 'main')
        builds.release.set()

        assert second is IndexTickStatus.BUSY
        assert await first is IndexTickStatus.BUILT
        assert builds.calls == [(tmp_path, _HEAD)]

    async def test_a_finished_build_frees_the_next_tick(self, tmp_path):
        builds, clock = _Builds(), _Clock()
        indexer = _indexer(builds, clock=clock)

        await indexer.run_tick(tmp_path, _REFRESH, 'main')
        clock.now += timedelta(seconds=1800)
        status = await indexer.run_tick(tmp_path, _REFRESH, 'main')

        assert status is IndexTickStatus.BUILT
        assert len(builds.calls) == 2

    async def test_a_failed_build_logs_and_does_not_raise(self, tmp_path, caplog):
        builds = _Builds(fail=RuntimeError('graph build exploded'))
        indexer = _indexer(builds)

        with caplog.at_level(logging.WARNING, logger='orchestrator.task_selector_reach'):
            status = await indexer.run_tick(tmp_path, _REFRESH, 'main')

        assert status is IndexTickStatus.FAILED
        assert 'graph build exploded' in caplog.text
        assert _HEAD in caplog.text

    async def test_a_failed_build_is_retried_only_once_the_refresh_interval_has_passed(self, tmp_path):
        builds, clock = _Builds(fail=RuntimeError('graph build exploded')), _Clock()
        indexer = _indexer(builds, clock=clock)

        await indexer.run_tick(tmp_path, _REFRESH, 'main')
        clock.now += timedelta(seconds=1799)
        inside = await indexer.run_tick(tmp_path, _REFRESH, 'main')
        clock.now += timedelta(seconds=1)
        after = await indexer.run_tick(tmp_path, _REFRESH, 'main')

        assert (inside, after) == (IndexTickStatus.NOT_DUE, IndexTickStatus.FAILED)
        assert len(builds.calls) == 2


@pytest.mark.asyncio
class TestDefaultPorts:
    async def test_the_default_ports_build_the_index_of_mains_head_in_a_subprocess(self, tmp_path):
        repo = seed_repo(tmp_path / 'project', RepoSeed(files=tuple(_FILES.items()), message='seed'))
        head = GitCli(repo).main_head()

        status = await TaskSelectorIndexer(clock=lambda: _NOW).run_tick(repo, _REFRESH, 'main')

        assert status is IndexTickStatus.BUILT
        stored = await asyncio.to_thread(latest_index, repo)
        assert stored is not None
        assert stored.commit == head
        assert stored.reachable_tests(['pkg/core.py']) == {'tests/test_transitive.py', 'tests/test_local.py'}

    async def test_a_failed_subprocess_build_is_a_failed_tick_naming_the_commit(self, tmp_path, caplog):
        repo = seed_repo(tmp_path / 'project', RepoSeed(files=tuple(_FILES.items()), message='seed'))
        missing = '0' * 40
        indexer = TaskSelectorIndexer(head=lambda _root, _ref: missing, clock=lambda: _NOW)

        with caplog.at_level(logging.WARNING, logger='orchestrator.task_selector_reach'):
            status = await indexer.run_tick(repo, _REFRESH, 'main')

        assert status is IndexTickStatus.FAILED
        assert missing in caplog.text
        assert not index_dir(repo).exists()


def test_the_index_build_is_launched_niced(tmp_path):
    assert index_command(tmp_path, 'abc123') == [
        'nice', '-n', str(INDEX_NICENESS), sys.executable, '-m', 'orchestrator.cli', 'task-selector', 'index',
        '--project-root', str(tmp_path), '--commit', 'abc123',
    ]


class TestIndexService:
    def _service(self, config: Callable[[], OrchestratorConfig], indexer: TaskSelectorIndexer) -> BackgroundService:
        return task_selector_index_service(
            config, backoff=BackoffPolicy(), stop_timeout_secs=5.0, max_failure_logs=3, streak_port=None,
            indexer=indexer,
        )

    def test_the_service_is_named_and_paced(self, tmp_path):
        service = self._service(lambda: OrchestratorConfig(project_root=tmp_path), _indexer(_Builds()))

        assert isinstance(service, BackgroundService)
        assert (service.name, service.interval_secs) == (INDEX_SERVICE_NAME, INDEX_CHECK_INTERVAL_SECS)
        assert INDEX_SERVICE_NAME == 'task-selector-index'

    @pytest.mark.asyncio
    async def test_a_pass_ticks_the_configured_project_on_its_main_branch(self, tmp_path):
        config = OrchestratorConfig(project_root=tmp_path, task_test_selector=_REFRESH)
        builds, heads = _Builds(), _Heads()

        assert await self._service(lambda: config, _indexer(builds, heads)).pass_fn() is None

        assert builds.calls == [(tmp_path, _HEAD)]
        assert [(root, ref) for root, ref, _thread in heads.reads] == [(tmp_path, config.git.main_branch)]

    @pytest.mark.asyncio
    async def test_a_pass_reads_the_config_per_pass(self, tmp_path):
        current = [OrchestratorConfig(project_root=tmp_path, task_test_selector=_REFRESH)]
        builds = _Builds()
        service = self._service(lambda: current[0], _indexer(builds))
        current[0] = OrchestratorConfig(
            project_root=tmp_path, task_test_selector=TaskTestSelectorConfig(mode=SelectorMode.OFF),
        )

        await service.pass_fn()

        assert builds.calls == []
