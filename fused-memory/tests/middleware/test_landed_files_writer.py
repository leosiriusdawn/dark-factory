"""The landed-files writer (PRD C5): the files a merge landed, read from real git, and the done hook."""

from __future__ import annotations

import contextlib
import json
import logging
from collections.abc import AsyncIterator
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path

import pytest
from _fm_git_repos import ScriptedGitRunner, _init_git_repo
from _merged_branch_repo import (
    commit_file,
    delete_file,
    first_parent_diff,
    git,
    merge_already_on_main,
    merge_no_ff,
    rename_file,
)
from _out_of_band_task_writes import write_task_out_of_band
from shared.git_async import GitResult, run_git
from shared.task_timestamp import format_task_timestamp

from fused_memory.backends.landed_files_index import parse_landed_files_query
from fused_memory.backends.sqlite_task_backend import SqliteTaskBackend
from fused_memory.config.schema import TaskmasterConfig
from fused_memory.middleware.landed_files_writer import (
    LandingUnreadable,
    index_merged_completion,
    read_landing,
)

pytestmark = pytest.mark.medium

UNKNOWN_COMMIT = '0123456789abcdef' * 2 + '01234567'
TIMED_OUT = GitResult(-9, '', 'timed out', timed_out=True)


@dataclass(frozen=True)
class MergedRepo:
    repo: Path
    root: str
    merge: str
    unrelated: str


def _merged_repo(tmp_path: Path) -> MergedRepo:
    """A task branch that adds, edits, deletes and renames, merged after an unrelated main commit."""
    repo = tmp_path / 'project'
    _init_git_repo(repo)
    commit_file(repo, 'old.py', 'old = 1\n', 'add old')
    commit_file(repo, 'gone.py', 'gone = 1\n', 'add gone')
    git(repo, 'checkout', '-q', '-b', 'task/7', 'main')
    commit_file(repo, 'new.py', 'new = 1\n', 'add new')
    commit_file(repo, 'seed.txt', 'seed edited\n', 'edit seed')
    delete_file(repo, 'gone.py', 'drop gone')
    rename_file(repo, 'old.py', 'moved.py', 'move old')
    git(repo, 'checkout', '-q', 'main')
    commit_file(repo, 'unrelated.py', 'unrelated = 1\n', 'unrelated main commit')
    merge = merge_no_ff(repo, 'task/7')
    return MergedRepo(repo, str(repo.resolve()), merge, 'unrelated.py')



def _empty_merge_repo(tmp_path: Path) -> tuple[Path, str, str]:
    """(repo, root, merge) for a merge whose change reached ``main`` before it."""
    repo = tmp_path / 'project'
    _init_git_repo(repo)
    merge = merge_already_on_main(repo, 'task/6', 'z.py')
    return repo, str(repo.resolve()), merge


def _writer_warnings(caplog: pytest.LogCaptureFixture) -> list[str]:
    return [
        record.getMessage() for record in caplog.records
        if record.name == 'fused_memory.middleware.landed_files_writer'
        and record.levelno == logging.WARNING
    ]


def _committer_date(repo: Path, merge: str) -> str:
    return format_task_timestamp(datetime.fromisoformat(git(repo, 'show', '-s', '--format=%cI', merge)))


@contextlib.asynccontextmanager
async def _backend(root: str) -> AsyncIterator[SqliteTaskBackend]:
    backend = SqliteTaskBackend(TaskmasterConfig(project_root=root))
    await backend.start()
    try:
        yield backend
    finally:
        await backend.close()


async def _indexed_tasks(backend: SqliteTaskBackend, root: str, paths: set[str]) -> list[dict]:
    reply = await backend.find_tasks_by_landed_files(root, parse_landed_files_query(paths=sorted(paths)))
    return [dict(task) for task in reply['tasks']]


class TestReadLanding:
    @pytest.mark.asyncio
    async def test_a_landing_is_the_merges_first_parent_diff_without_renames(self, tmp_path):
        merged = _merged_repo(tmp_path)

        landing = await read_landing(merged.root, 7, merged.merge, git_runner=run_git)

        expected = set(first_parent_diff(merged.repo, merged.merge))
        assert set(landing.paths) == expected
        assert {'old.py', 'moved.py', 'new.py', 'seed.txt', 'gone.py'} <= expected
        assert merged.unrelated not in landing.paths
        assert landing.task_id == 7
        assert landing.commit_sha == merged.merge
        assert landing.landed_at == _committer_date(merged.repo, merged.merge)

    @pytest.mark.asyncio
    async def test_a_non_ascii_path_lands_verbatim(self, tmp_path):
        repo = tmp_path / 'project'
        _init_git_repo(repo)
        git(repo, 'checkout', '-q', '-b', 'task/8', 'main')
        commit_file(repo, 'dossier/résumé.py', 'x = 1\n', 'add accented path')
        merge = merge_no_ff(repo, 'task/8')

        landing = await read_landing(str(repo), 8, merge, git_runner=run_git)

        assert landing.paths == ('dossier/résumé.py',)

    @pytest.mark.parametrize(
        'runner',
        [
            pytest.param(run_git, id='unknown-commit'),
            pytest.param(ScriptedGitRunner({'diff': TIMED_OUT}), id='timed-out-diff'),
            pytest.param(ScriptedGitRunner({'diff': FileNotFoundError(2, 'No such file or directory')}), id='runner-raises'),
        ],
    )
    @pytest.mark.asyncio
    async def test_an_unreadable_landing_names_its_commit(self, tmp_path, runner):
        merged = _merged_repo(tmp_path)
        commit = UNKNOWN_COMMIT if runner is run_git else merged.merge

        with pytest.raises(LandingUnreadable) as excinfo:
            await read_landing(merged.root, 7, commit, git_runner=runner)

        assert commit in str(excinfo.value)

    @pytest.mark.parametrize('commit', ['--output=/tmp/landed', 'HEAD', 'deadbeef^1'])
    @pytest.mark.asyncio
    async def test_a_commit_that_is_not_a_hex_sha_is_unreadable_before_any_git_call(
        self, tmp_path, commit,
    ):
        merged = _merged_repo(tmp_path)
        runner = ScriptedGitRunner({})

        with pytest.raises(LandingUnreadable) as excinfo:
            await read_landing(merged.root, 7, commit, git_runner=runner)

        assert commit in str(excinfo.value)
        assert runner.calls == []

    @pytest.mark.asyncio
    async def test_a_merge_already_on_main_is_a_landing_with_no_paths(self, tmp_path):
        repo, root, merge = _empty_merge_repo(tmp_path)

        landing = await read_landing(root, 6, merge, git_runner=run_git)

        assert landing.paths == ()
        assert landing.commit_sha == merge
        assert landing.landed_at == _committer_date(repo, merge)

    @pytest.mark.asyncio
    async def test_every_git_call_carries_a_timeout(self, tmp_path):
        merged = _merged_repo(tmp_path)
        runner = ScriptedGitRunner({})

        await read_landing(merged.root, 7, merged.merge, git_runner=runner)

        assert runner.calls
        assert all(call.timeout is not None for call in runner.calls)


class TestIndexMergedCompletion:
    @pytest.mark.asyncio
    async def test_a_merged_completion_is_indexed(self, tmp_path):
        merged = _merged_repo(tmp_path)
        async with _backend(merged.root) as backend:
            task_id = int((await backend.add_task(project_root=merged.root, title='T'))['id'])

            await index_merged_completion(
                backend, merged.root, task_id, {'kind': 'merged', 'commit': merged.merge},
                tag=None, git_runner=run_git,
            )
            tasks = await _indexed_tasks(backend, merged.root, set(first_parent_diff(merged.repo, merged.merge)))

        assert [task['task_id'] for task in tasks] == [str(task_id)]
        assert set(tasks[0]['matched_paths']) == set(first_parent_diff(merged.repo, merged.merge))
        assert tasks[0]['commit'] == merged.merge

    @pytest.mark.parametrize(
        ('provenance', 'tag'),
        [
            pytest.param({'kind': 'found_on_main'}, None, id='found-on-main'),
            pytest.param(None, None, id='no-provenance'),
            pytest.param({'kind': 'merged'}, 'feature-tag', id='non-default-tag'),
        ],
    )
    @pytest.mark.asyncio
    async def test_anything_but_a_merged_default_tag_completion_is_skipped(
        self, tmp_path, provenance, tag,
    ):
        merged = _merged_repo(tmp_path)
        if provenance is not None:
            provenance = {**provenance, 'commit': merged.merge}
        runner = ScriptedGitRunner({})
        async with _backend(merged.root) as backend:
            task_id = int((await backend.add_task(project_root=merged.root, title='T'))['id'])

            await index_merged_completion(
                backend, merged.root, task_id, provenance, tag=tag, git_runner=runner,
            )
            tasks = await _indexed_tasks(backend, merged.root, set(first_parent_diff(merged.repo, merged.merge)))

        assert runner.calls == []
        assert tasks == []

    @pytest.mark.asyncio
    async def test_a_failed_listing_is_logged_once_and_never_raised(self, tmp_path, caplog):
        merged = _merged_repo(tmp_path)
        async with _backend(merged.root) as backend:
            task_id = int((await backend.add_task(project_root=merged.root, title='T'))['id'])

            with caplog.at_level(logging.WARNING, logger='fused_memory.middleware.landed_files_writer'):
                await index_merged_completion(
                    backend, merged.root, task_id, {'kind': 'merged', 'commit': merged.merge},
                    tag=None, git_runner=ScriptedGitRunner({'diff': TIMED_OUT}),
                )
            tasks = await _indexed_tasks(backend, merged.root, set(first_parent_diff(merged.repo, merged.merge)))

        assert tasks == []
        warnings = _writer_warnings(caplog)
        assert len(warnings) == 1, warnings
        assert str(task_id) in warnings[0] and merged.merge in warnings[0]

    @pytest.mark.asyncio
    async def test_a_merge_already_on_main_is_indexed_without_a_warning(self, tmp_path, caplog):
        repo, root, merge = _empty_merge_repo(tmp_path)
        provenance = {'kind': 'merged', 'commit': merge}
        async with _backend(root) as backend:
            task_id = int((await backend.add_task(project_root=root, title='T'))['id'])
            write_task_out_of_band(
                root, str(task_id), status='done', metadata=json.dumps({'done_provenance': provenance}),
            )

            with caplog.at_level(logging.WARNING, logger='fused_memory.middleware.landed_files_writer'):
                await index_merged_completion(
                    backend, root, task_id, provenance, tag=None, git_runner=run_git,
                )
            unindexed = await backend.unindexed_merged_completions(root)
            reply = await backend.find_tasks_by_landed_files(root, parse_landed_files_query(paths=['z.py']))

        assert _writer_warnings(caplog) == []
        assert unindexed == []
        assert reply['unindexed_merged_tasks'] == 0
        assert reply['indexed_through'] == _committer_date(repo, merge)
