"""The fused-memory backend is the one place the status-transition verdict is enforced (task 9248).

Both status writers, ``SqliteTaskBackend.set_task_status`` and
``set_status_and_stamp_audit``, require the writing ``actor`` and apply
``shared/src/shared/task_transitions.py::transition_verdict`` to the row's
stored status inside their own write unit. A terminal exit without a reopen
reason is refused whatever the enforce flag says (boundary row 14); an edge
outside the actor's table is refused only under
``TaskStatusConfig(enforce_transitions=True)`` and otherwise logged
(boundary row 15). These tests drive a real backend on ``tmp_path``.
"""

from __future__ import annotations

import logging
import uuid
from typing import Any

import pytest
from shared.task_transitions import ActorClass

from fused_memory.backends.sqlite_task_backend import SqliteTaskBackend
from fused_memory.backends.task_backend_errors import IllegalTransitionError
from fused_memory.config.schema import TaskmasterConfig, TaskStatusConfig

pytestmark = [pytest.mark.medium, pytest.mark.asyncio]

_LOGGER = 'fused_memory.backends.sqlite_task_backend'
_WOULD_REJECT = 'illegal_transition would-reject in-progress->pending actor=reconciliation'


async def _backend(tmp_path, task_status: TaskStatusConfig | None) -> SqliteTaskBackend:
    backend = SqliteTaskBackend(
        TaskmasterConfig(project_root=str(tmp_path)), task_status=task_status,
    )
    await backend.start()
    return backend


async def _seed(backend: SqliteTaskBackend, root: str, status: str) -> str:
    """Add a pending row and move it to *status* with one legal HUMAN write."""
    created = await backend.add_task(project_root=root, title=f't-{uuid.uuid4().hex[:8]}')
    task_id = str(created['id'])
    if status != 'pending':
        await backend.set_task_status(task_id, status, root, actor=ActorClass.HUMAN)
    return task_id


async def _status(backend: SqliteTaskBackend, root: str, task_id: str) -> str:
    return (await backend.get_statuses(root))[task_id]


async def _metadata(backend: SqliteTaskBackend, root: str, task_id: str) -> dict:
    task = await backend.get_task(task_id, root)
    return task.get('metadata') or {}


# ── Row 14: terminal exit without a reopen reason ──────────────────────


async def test_row_14_terminal_exit_without_reason_is_refused_with_enforce_off(tmp_path):
    root = str(tmp_path)
    backend = await _backend(tmp_path, TaskStatusConfig(enforce_transitions=False))
    try:
        task_id = await _seed(backend, root, 'done')

        with pytest.raises(IllegalTransitionError) as refused:
            await backend.set_task_status(task_id, 'pending', root, actor=ActorClass.ORCHESTRATOR)

        error = refused.value.to_error_dict()
        assert error['error'] == 'terminal_exit_rejected'
        assert (error['from_status'], error['to_status']) == ('done', 'pending')
        assert await _status(backend, root, task_id) == 'done'
    finally:
        await backend.close()


async def test_row_14_atomic_writer_refuses_and_persists_no_audit_stamp(tmp_path):
    root = str(tmp_path)
    backend = await _backend(tmp_path, TaskStatusConfig(enforce_transitions=False))
    try:
        task_id = await _seed(backend, root, 'done')
        before = await _metadata(backend, root, task_id)

        with pytest.raises(IllegalTransitionError) as refused:
            await backend.set_status_and_stamp_audit(
                task_id, 'pending', root,
                audit_fields={'reopen_from': 'done'}, actor=ActorClass.ORCHESTRATOR,
            )

        assert refused.value.to_error_dict()['error'] == 'terminal_exit_rejected'
        assert await _status(backend, root, task_id) == 'done'
        after = await _metadata(backend, root, task_id)
        assert after == before
        assert not any(key.startswith('reopen_') for key in after)
    finally:
        await backend.close()


async def test_row_14_both_writers_land_a_reopen_that_carries_a_reason(tmp_path):
    root = str(tmp_path)
    backend = await _backend(tmp_path, TaskStatusConfig(enforce_transitions=False))
    try:
        plain = await _seed(backend, root, 'done')
        atomic = await _seed(backend, root, 'done')

        await backend.set_task_status(
            plain, 'pending', root, actor=ActorClass.ORCHESTRATOR, reopen_reason='re-scope',
        )
        await backend.set_status_and_stamp_audit(
            atomic, 'pending', root,
            audit_fields={'reopen_from': 'done', 'reopen_reason': 're-scope'},
            actor=ActorClass.ORCHESTRATOR, reopen_reason='re-scope',
        )

        assert await _status(backend, root, plain) == 'pending'
        assert await _status(backend, root, atomic) == 'pending'
    finally:
        await backend.close()


async def test_both_writers_require_an_actor(tmp_path):
    root = str(tmp_path)
    backend = await _backend(tmp_path, None)
    try:
        task_id = await _seed(backend, root, 'pending')

        # Untyped handles: the point is the runtime refusal of a call the
        # type checker would already reject.
        plain: Any = backend.set_task_status
        atomic: Any = backend.set_status_and_stamp_audit
        with pytest.raises(TypeError):
            await plain(task_id, 'in-progress', root)
        with pytest.raises(TypeError):
            await atomic(task_id, 'in-progress', root, audit_fields={})
        assert await _status(backend, root, task_id) == 'pending'
    finally:
        await backend.close()


# ── Row 15: an edge outside the actor's table ──────────────────────────


async def test_row_15_unenforced_edge_logs_and_lands(tmp_path, caplog):
    root = str(tmp_path)
    backend = await _backend(tmp_path, TaskStatusConfig(enforce_transitions=False))
    try:
        task_id = await _seed(backend, root, 'in-progress')

        with caplog.at_level(logging.WARNING, logger=_LOGGER):
            await backend.set_task_status(
                task_id, 'pending', root, actor=ActorClass.RECONCILIATION,
            )

        assert any(
            r.levelno == logging.WARNING and _WOULD_REJECT in r.getMessage()
            for r in caplog.records
        ), [r.getMessage() for r in caplog.records]
        assert await _status(backend, root, task_id) == 'pending'
    finally:
        await backend.close()


async def test_row_15_enforced_edge_is_refused(tmp_path):
    root = str(tmp_path)
    backend = await _backend(tmp_path, TaskStatusConfig(enforce_transitions=True))
    try:
        task_id = await _seed(backend, root, 'in-progress')

        with pytest.raises(IllegalTransitionError) as refused:
            await backend.set_task_status(
                task_id, 'pending', root, actor=ActorClass.RECONCILIATION,
            )

        error = refused.value.to_error_dict()
        assert error['error'] == 'illegal_transition'
        assert error['actor'] == 'reconciliation'
        assert await _status(backend, root, task_id) == 'in-progress'
    finally:
        await backend.close()


async def test_default_backend_logs_edges_and_still_refuses_terminal_exits(tmp_path, caplog):
    root = str(tmp_path)
    backend = await _backend(tmp_path, None)
    try:
        live = await _seed(backend, root, 'in-progress')
        closed = await _seed(backend, root, 'cancelled')

        with caplog.at_level(logging.WARNING, logger=_LOGGER):
            await backend.set_task_status(live, 'pending', root, actor=ActorClass.RECONCILIATION)
        with pytest.raises(IllegalTransitionError) as refused:
            await backend.set_task_status(closed, 'pending', root, actor=ActorClass.HUMAN)

        assert any(_WOULD_REJECT in r.getMessage() for r in caplog.records)
        assert await _status(backend, root, live) == 'pending'
        assert refused.value.to_error_dict()['error'] == 'terminal_exit_rejected'
        assert await _status(backend, root, closed) == 'cancelled'
    finally:
        await backend.close()


async def test_human_on_the_same_edge_logs_nothing(tmp_path, caplog):
    root = str(tmp_path)
    backend = await _backend(tmp_path, TaskStatusConfig(enforce_transitions=True))
    try:
        task_id = await _seed(backend, root, 'in-progress')

        with caplog.at_level(logging.WARNING, logger=_LOGGER):
            await backend.set_task_status(task_id, 'pending', root, actor=ActorClass.HUMAN)

        assert not any('illegal_transition' in r.getMessage() for r in caplog.records)
        assert await _status(backend, root, task_id) == 'pending'
    finally:
        await backend.close()
