"""submit_task and update_task refuse the retired metadata.files_to_modify (PRD review-all-s10 row 27).

The refusal judges a caller's incoming metadata keys only. It answers
``files_to_modify_retired`` (``FilesToModifyRetiredError``) with a hint naming
``metadata.files`` and a ``repaired_call`` whose metadata moves the paths into
``files``, and nothing is written. A stored row that still carries the key is
never refused: an unrelated write to it lands, and the stored key is left
alone, unread.
"""
from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pytest
from _hermetic_task_stack import HermeticTaskStack, hermetic_task_stack

pytestmark = pytest.mark.asyncio


def _assert_refused(answer: dict[str, Any], *, repaired_files: list[str]) -> None:
    assert answer.get('success') is False, answer
    assert answer.get('error') == 'files_to_modify_retired', answer
    assert answer.get('error_type') == 'FilesToModifyRetiredError', answer
    assert 'metadata.files' in answer.get('hint', ''), answer
    repaired = answer['repaired_call']['metadata']
    assert repaired['files'] == repaired_files
    assert 'files_to_modify' not in repaired


async def _rows(stack: HermeticTaskStack) -> list[dict[str, Any]]:
    return (await stack.backend.get_tasks(project_root=stack.root))['tasks']


async def test_submit_task_refuses_the_retired_key_and_creates_nothing(tmp_path: Path) -> None:
    async with hermetic_task_stack(tmp_path) as stack:
        answer = await stack.call('submit_task', {
            'project_root': stack.root, 'title': 'Fix the parser', 'description': 'd',
            'metadata': {'files_to_modify': ['a.py']},
        })

        _assert_refused(answer, repaired_files=['a.py'])
        assert 'ticket' not in answer
        assert await _rows(stack) == []


async def test_planning_mode_submit_task_refuses_the_retired_key_too(tmp_path: Path) -> None:
    async with hermetic_task_stack(tmp_path) as stack:
        answer = await stack.call('submit_task', {
            'project_root': stack.root, 'title': 'Fix the parser', 'description': 'd',
            'planning_mode': True, 'metadata': {'files_to_modify': ['a.py']},
        })

        _assert_refused(answer, repaired_files=['a.py'])
        assert await _rows(stack) == []


async def test_update_task_refuses_the_retired_key_and_leaves_the_row_unchanged(tmp_path: Path) -> None:
    async with hermetic_task_stack(tmp_path) as stack:
        task_id = await stack.file_task('Fix the parser', metadata={'files': ['a.py']})
        before = (await stack.backend.get_task(task_id, project_root=stack.root))['metadata']

        answer = await stack.call('update_task', {
            'id': task_id, 'project_root': stack.root,
            'metadata': {'files_to_modify': ['b.py']}, 'metadata_mode': 'merge',
        })

        _assert_refused(answer, repaired_files=['b.py'])
        after = (await stack.backend.get_task(task_id, project_root=stack.root))['metadata']
        assert after == before


async def test_a_stored_legacy_key_is_never_refused_on_an_unrelated_write(tmp_path: Path) -> None:
    async with hermetic_task_stack(tmp_path) as stack:
        added = await stack.backend.add_task(
            project_root=stack.root, title='Legacy row',
            metadata=json.dumps({'files': ['a.py'], 'files_to_modify': ['b.py']}),
        )
        task_id = added['id']

        answer = await stack.call('update_task', {
            'id': task_id, 'project_root': stack.root,
            'metadata': {'x_note': 1}, 'metadata_mode': 'merge',
        })

        assert answer.get('success') is not False and 'error' not in answer, answer
        stored = (await stack.backend.get_task(task_id, project_root=stack.root))['metadata']
        assert stored['x_note'] == 1
        assert stored['files_to_modify'] == ['b.py']
        assert stored['files'] == ['a.py']
