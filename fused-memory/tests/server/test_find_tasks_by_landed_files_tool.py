"""The ``find_tasks_by_landed_files`` MCP tool end to end over real merges (PRD C5, B20-B22)."""

from __future__ import annotations

import subprocess
from pathlib import Path

import pytest
from _fused_memory_tool_surface import FUSED_MEMORY_TOOL_PREFIX, registered_fused_memory_tools
from _landed_files_stack import LandedFilesStack, landed_files_stack
from _merged_branch_repo import merge_branch_writing

pytestmark = pytest.mark.medium

TOOL = 'find_tasks_by_landed_files'
EMPTY_REPLY = {'indexed_through': None, 'unindexed_merged_tasks': 0, 'tasks': [], 'omitted': 0}


def _first_parent_diff(repo: Path, merge: str) -> list[str]:
    listing = subprocess.run(
        ['git', '-C', str(repo), 'diff', '--no-renames', '--name-only', f'{merge}^1', merge],
        check=True, capture_output=True, text=True,
    ).stdout
    return sorted(listing.split())


async def _merged_task(
    stack: LandedFilesStack, title: str, paths: list[str],
) -> tuple[str, str]:
    """Seed a task, merge a branch writing *paths*, close it done through the tool; return (id, merge)."""
    task_id = str(await stack.seed(title))
    merge = merge_branch_writing(stack.repo, f'task/{task_id}', paths, tag_text=title)
    closed = await stack.call(
        'set_task_status', id=task_id, status='done',
        done_provenance={'kind': 'merged', 'commit': merge}, agent_id='orchestrator',
    )
    assert 'error' not in closed, closed
    return task_id, merge


def _ids(reply: dict) -> list[str]:
    return [task['task_id'] for task in reply['tasks']]


@pytest.mark.asyncio
async def test_a_fresh_store_says_nothing_was_indexed(tmp_path):
    async with landed_files_stack(tmp_path) as stack:
        assert await stack.call(TOOL, paths=['a.py']) == EMPTY_REPLY


@pytest.mark.asyncio
async def test_a_merged_close_is_found_by_its_paths(tmp_path):
    async with landed_files_stack(tmp_path) as stack:
        task_id, merge = await _merged_task(stack, 'Ship T', ['src/t.py', 'docs/t.md'])
        one = await stack.call(TOOL, paths=['src/t.py'])
        diff = _first_parent_diff(stack.repo, merge)
        every = await stack.call(TOOL, paths=[*diff, 'never/touched.py'])

    [entry] = one['tasks']
    assert entry['task_id'] == task_id
    assert (entry['title'], entry['status']) == ('Ship T', 'done')
    assert entry['commit'] == merge
    assert entry['landed_at']
    assert entry['matched_paths'] == ['src/t.py']
    assert isinstance(entry['score'], float)
    assert every['tasks'][0]['matched_paths'] == diff
    assert one['unindexed_merged_tasks'] == 0
    assert one['indexed_through'] == entry['landed_at']


@pytest.mark.asyncio
async def test_ranking_exclusion_limit_since_and_found_on_main(tmp_path):
    async with landed_files_stack(tmp_path) as stack:
        t_id, t_merge = await _merged_task(stack, 'T', ['busy.py', 't_only.py'])
        await _merged_task(stack, 'U', ['busy.py'])
        await _merged_task(stack, 'V', ['busy.py'])
        y_id, _ = await _merged_task(stack, 'Y', ['y_only.py'])
        found = str(await stack.seed('F'))
        found_close = await stack.call(
            'set_task_status', id=found, status='done',
            done_provenance={'kind': 'found_on_main', 'commit': t_merge, 'note': 'shipped by T'},
            agent_id='orchestrator',
        )

        ranked = await stack.call(TOOL, paths=['busy.py', 'y_only.py'])
        excluded = await stack.call(TOOL, paths=['busy.py', 'y_only.py'], exclude_task_ids=[y_id])
        limited = await stack.call(TOOL, paths=['busy.py'], limit=1)
        late = await stack.call(TOOL, paths=['busy.py'], since='2999-01-01T00:00:00Z')
        t_paths = await stack.call(TOOL, paths=_first_parent_diff(stack.repo, t_merge))

    assert 'error' not in found_close, found_close
    assert _ids(ranked)[0] == y_id
    assert ranked['tasks'][0]['score'] == pytest.approx(1.0)
    [t_entry] = [task for task in ranked['tasks'] if task['task_id'] == t_id]
    assert t_entry['score'] == pytest.approx(1 / 3)
    assert y_id not in _ids(excluded)
    assert t_id in _ids(excluded)
    assert len(limited['tasks']) == 1 and limited['omitted'] == 2
    assert late['tasks'] == [] and late['indexed_through'] is not None
    assert found not in _ids(t_paths)
    assert all(found not in _ids(reply) for reply in (ranked, excluded, limited))


@pytest.mark.parametrize(
    ('args', 'named'),
    [
        pytest.param({'paths': [f'p{i}.py' for i in range(201)]}, '200', id='too-many-paths'),
        pytest.param({'paths': ['a.py'], 'since': '2026-12-01T10:00:00'}, '2026-12-01T10:00:00', id='naive-since'),
        pytest.param({'paths': ['a.py'], 'exclude_task_ids': ['x']}, "'x'", id='non-numeric-exclude'),
        pytest.param({'paths': ['a.py'], 'limit': 0}, 'limit', id='zero-limit'),
    ],
)
@pytest.mark.asyncio
async def test_invalid_input_answers_a_validation_error(tmp_path, args, named):
    async with landed_files_stack(tmp_path) as stack:
        reply = await stack.call(TOOL, **args)

    assert reply['error_type'] == 'ValidationError'
    assert named in reply['error']


@pytest.mark.asyncio
async def test_an_invalid_project_root_answers_as_find_tasks_by_metadata_does(tmp_path):
    async with landed_files_stack(tmp_path) as stack:
        reply = await stack.call(TOOL, paths=['a.py'], project_root='relative/root')
        metadata_reply = await stack.call('find_tasks_by_metadata', key='files', project_root='relative/root')

    assert 'error' in reply
    assert reply == metadata_reply


@pytest.mark.asyncio
async def test_caller_identity_changes_nothing(tmp_path):
    async with landed_files_stack(tmp_path) as stack:
        await _merged_task(stack, 'T', ['a.py'])
        plain = await stack.call(TOOL, paths=['a.py'])
        attributed = await stack.call(
            TOOL, paths=['a.py'], caller_agent_id='briefing', caller_task_id='42',
        )

    assert attributed == plain


def test_the_registered_schema():
    schema = registered_fused_memory_tools()[FUSED_MEMORY_TOOL_PREFIX + TOOL].inputSchema

    assert sorted(schema['required']) == ['paths', 'project_root']
    assert set(schema['properties']) == {
        'paths', 'project_root', 'since', 'exclude_task_ids', 'limit',
        'caller_agent_id', 'caller_task_id',
    }
