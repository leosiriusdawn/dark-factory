"""A merged done write indexes the merge's files (PRD C5, B20) and never fails because of the index."""

from __future__ import annotations

import logging
import re
import subprocess
from pathlib import Path

import pytest
from _fm_git_repos import ScriptedGitRunner
from _landed_files_stack import LandedFilesStack, landed_files_stack
from _merged_branch_repo import commit_file, git, merge_branch_writing
from shared.git_async import GitResult

from fused_memory.backends.landed_files_index import LandedFilesResult, parse_landed_files_query

pytestmark = pytest.mark.medium

TASK_STORE_FORM = r'\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{3}Z'
WRITER_LOGGER = 'fused_memory.middleware.landed_files_writer'


def _first_parent_diff(repo: Path, merge: str) -> list[str]:
    listing = subprocess.run(
        ['git', '-C', str(repo), 'diff', '--no-renames', '--name-only', f'{merge}^1', merge],
        check=True, capture_output=True, text=True,
    ).stdout
    return sorted(listing.split())


async def _lookup(stack: LandedFilesStack, paths: list[str]) -> LandedFilesResult:
    return await stack.backend.find_tasks_by_landed_files(
        stack.root, parse_landed_files_query(paths=paths),
    )


async def _close_merged(stack: LandedFilesStack, task_id: int, merge: str) -> dict:
    return await stack.interceptor.set_task_status(
        str(task_id), 'done', stack.root,
        done_provenance={'kind': 'merged', 'commit': merge}, agent_id='orchestrator',
    )


@pytest.mark.asyncio
async def test_a_merged_done_write_indexes_the_merge(tmp_path):
    async with landed_files_stack(tmp_path) as stack:
        task_id = await stack.seed('Ship x and y')
        merge = merge_branch_writing(stack.repo, 'task/1', ['a/x.py', 'b/y.py'])

        result = await _close_merged(stack, task_id, merge)
        diff = _first_parent_diff(stack.repo, merge)
        reply = await _lookup(stack, [*diff, 'seed.txt', 'unrelated.py'])

    assert 'error' not in result, result
    [entry] = reply['tasks']
    assert entry['task_id'] == str(task_id)
    assert entry['matched_paths'] == diff
    assert entry['commit'] == merge
    assert re.fullmatch(TASK_STORE_FORM, entry['landed_at'])
    assert reply['unindexed_merged_tasks'] == 0


@pytest.mark.asyncio
async def test_a_found_on_main_close_writes_no_rows(tmp_path):
    async with landed_files_stack(tmp_path) as stack:
        task_id = await stack.seed('Already shipped')
        merge = merge_branch_writing(stack.repo, 'task/9', ['a/x.py'])

        result = await stack.interceptor.set_task_status(
            str(task_id), 'done', stack.root,
            done_provenance={
                'kind': 'found_on_main', 'commit': merge, 'note': 'shipped by another branch',
            },
            agent_id='orchestrator',
        )
        reply = await _lookup(stack, _first_parent_diff(stack.repo, merge))

    assert 'error' not in result, result
    assert reply == {'indexed_through': None, 'unindexed_merged_tasks': 0, 'tasks': [], 'omitted': 0}


@pytest.mark.asyncio
async def test_a_failing_listing_never_fails_the_status_change(tmp_path, caplog):
    runner = ScriptedGitRunner({'diff': GitResult(-9, '', 'timed out', timed_out=True)})
    async with landed_files_stack(tmp_path, git_runner=runner) as stack:
        task_id = await stack.seed('Merged while git is slow')
        merge = merge_branch_writing(stack.repo, 'task/1', ['a/x.py'])

        with caplog.at_level(logging.WARNING, logger=WRITER_LOGGER):
            result = await _close_merged(stack, task_id, merge)
        task = await stack.interceptor.get_task(str(task_id), stack.root)
        reply = await _lookup(stack, _first_parent_diff(stack.repo, merge))

    assert 'error' not in result, result
    assert task['status'] == 'done'
    assert task['metadata']['done_provenance']['kind'] == 'merged'
    assert task['metadata']['done_provenance']['commit'] == merge
    assert reply['tasks'] == []
    assert reply['indexed_through'] is None
    assert reply['unindexed_merged_tasks'] == 1
    warnings = [
        record.getMessage() for record in caplog.records
        if record.name == WRITER_LOGGER and record.levelno == logging.WARNING
    ]
    assert len(warnings) == 1 and str(task_id) in warnings[0], warnings


@pytest.mark.asyncio
async def test_a_done_write_refused_by_a_gate_writes_no_rows(tmp_path):
    async with landed_files_stack(tmp_path) as stack:
        task_id = await stack.seed('Never merged')
        git(stack.repo, 'checkout', '-q', '-b', 'task/1', 'main')
        unmerged = commit_file(stack.repo, 'a/x.py', 'x = 1\n', 'unmerged work')
        git(stack.repo, 'checkout', '-q', 'main')

        result = await _close_merged(stack, task_id, unmerged)
        reply = await _lookup(stack, ['a/x.py'])

    assert 'error' in result, result
    assert reply['tasks'] == []
    assert reply['indexed_through'] is None
