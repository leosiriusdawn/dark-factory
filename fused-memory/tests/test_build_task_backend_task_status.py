"""``server/main.py::_build_task_backend`` hands the loaded ``task_status`` to the backend (task 9248).

The backend's status writers are the one enforcement point of the
transition verdict, so the server must build its backend with the
configured ``TaskStatusConfig``. Every store here is rooted at ``tmp_path``,
never the configured project root.
"""

from __future__ import annotations

import json
import logging
import uuid

import pytest
from pydantic import ValidationError
from shared.task_transitions import ActorClass

from fused_memory.backends.sqlite_task_backend import SqliteTaskBackend
from fused_memory.backends.task_backend_errors import IllegalTransitionError
from fused_memory.config.schema import FusedMemoryConfig, TaskMetadataConfig, TaskStatusConfig
from fused_memory.server.main import _build_task_backend

pytestmark = [pytest.mark.medium, pytest.mark.asyncio]


async def _started(config: FusedMemoryConfig) -> SqliteTaskBackend:
    backend = await _build_task_backend(config)
    await backend.start()
    return backend


async def _in_progress_row(backend: SqliteTaskBackend, root: str) -> str:
    created = await backend.add_task(project_root=root, title=f't-{uuid.uuid4().hex[:8]}')
    task_id = str(created['id'])
    await backend.set_task_status(task_id, 'in-progress', root, actor=ActorClass.HUMAN)
    return task_id


async def test_the_committed_config_builds_a_backend_that_refuses_an_illegal_edge(tmp_path):
    config = FusedMemoryConfig()
    assert config.task_status.enforce_transitions is True, 'committed config.yaml enforces'
    root = str(tmp_path)
    backend = await _started(config)
    try:
        task_id = await _in_progress_row(backend, root)

        with pytest.raises(IllegalTransitionError) as refused:
            await backend.set_task_status(task_id, 'pending', root, actor=ActorClass.RECONCILIATION)

        assert refused.value.to_error_dict()['error'] == 'illegal_transition'
        assert (await backend.get_statuses(root))[task_id] == 'in-progress'
    finally:
        await backend.close()


async def test_a_log_mode_config_builds_a_backend_that_lands_and_warns(tmp_path, caplog):
    config = FusedMemoryConfig().model_copy(
        update={'task_status': TaskStatusConfig(enforce_transitions=False)},
    )
    root = str(tmp_path)
    backend = await _started(config)
    try:
        task_id = await _in_progress_row(backend, root)

        with caplog.at_level(logging.WARNING, logger='fused_memory.backends.sqlite_task_backend'):
            await backend.set_task_status(task_id, 'pending', root, actor=ActorClass.RECONCILIATION)

        assert (await backend.get_statuses(root))[task_id] == 'pending'
        assert any(
            'illegal_transition would-reject in-progress->pending actor=reconciliation'
            in r.getMessage()
            for r in caplog.records
        )
    finally:
        await backend.close()


async def test_task_metadata_enforce_is_still_honoured(tmp_path):
    config = FusedMemoryConfig().model_copy(
        update={'task_metadata': TaskMetadataConfig(enforce=True)},
    )
    root = str(tmp_path)
    backend = await _started(config)
    try:
        with pytest.raises(ValidationError):
            await backend.add_task(
                project_root=root, title='t', metadata=json.dumps({'task_kind': 'deterministic'}),
            )
        assert (await backend.get_tasks(project_root=root))['tasks'] == []
    finally:
        await backend.close()
