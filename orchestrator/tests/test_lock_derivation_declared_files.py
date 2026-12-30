"""CI boundary: the Scheduler derives a task's lock keys from what shared.declared_files reads.

``metadata.files`` has one reader, ``shared.declared_files.declared_files``
(PRD review-all-s10 C4): a plain string is one path, and the retired
``files_to_modify`` key is never read. A dispatch through the public
``acquire_next`` seam must lock exactly the keys ``derive_modules`` derives
from that reader's answer.
"""

from __future__ import annotations

from typing import Any
from unittest.mock import AsyncMock

import pytest
from shared.declared_files import declared_files
from shared.locking import modules_conflict, normalize_lock

from orchestrator.config import OrchestratorConfig
from orchestrator.module_charter import derive_modules
from orchestrator.scheduler import Scheduler

_RETIRED_KEY_PATH = 'other/pkg/b.py'


def _pending_row(task_id: str, metadata: dict[str, Any]) -> dict[str, Any]:
    return {
        'id': task_id,
        'title': f'Task {task_id}',
        'status': 'pending',
        'dependencies': [],
        'metadata': metadata,
    }


async def _dispatch_one(task_id: str, metadata: dict[str, Any]) -> tuple[Scheduler, list[str]]:
    """Dispatch the sole pending row through acquire_next; return the scheduler and the expected keys."""
    scheduler = Scheduler(OrchestratorConfig(max_per_module=1))
    scheduler.finish_startup()
    scheduler.get_tasks = AsyncMock(return_value=[_pending_row(task_id, metadata)])

    assignment = await scheduler.acquire_next()

    expected = derive_modules(declared_files(metadata), scheduler.config.lock_depth, task_id=task_id)
    assert assignment is not None and assignment.task_id == task_id
    assert assignment.modules == expected
    assert scheduler.held_lock_keys(task_id) == frozenset(expected)
    return scheduler, expected


@pytest.mark.asyncio
async def test_a_plain_string_files_declaration_locks_its_one_path():
    _, expected = await _dispatch_one('801', {'files': 'pkg/mod/a.py'})

    assert expected and expected != ['task-801'], (
        'a str metadata.files is one declared path, not "nothing declared": '
        f'it must derive its own lock keys, got {expected!r}'
    )


@pytest.mark.asyncio
async def test_the_retired_files_to_modify_key_contributes_no_lock():
    scheduler, expected = await _dispatch_one(
        '802', {'files': ['pkg/mod/a.py'], 'files_to_modify': [_RETIRED_KEY_PATH]},
    )

    assert expected != ['task-802']
    retired_key = normalize_lock(_RETIRED_KEY_PATH, scheduler.config.lock_depth)
    covering = sorted(
        key for key in scheduler.held_lock_keys('802') if modules_conflict(key, retired_key)
    )
    assert covering == [], (
        f'metadata.files_to_modify is retired and unread, yet held keys {covering!r} '
        f'cover {_RETIRED_KEY_PATH!r}'
    )
