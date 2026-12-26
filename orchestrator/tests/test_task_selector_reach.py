"""The task-role selector's reachability dimension: the reverse-import index and its store (task 8396)."""
from __future__ import annotations

import asyncio
import logging
import subprocess
from datetime import UTC, datetime, timedelta

import pytest
from _git_fixtures import RepoSeed, seed_repo
from _orch_helpers import git_env_with_ceiling

from orchestrator.merge_test_schedule.git_reads import GitCli
from orchestrator.task_selector_reach import (
    ReachIndex,
    ReachIndexError,
    build_reach_index,
    index_dir,
    latest_index,
    prune,
    write_index,
)
from orchestrator.verify_cache.graph_parts import PartStore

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
