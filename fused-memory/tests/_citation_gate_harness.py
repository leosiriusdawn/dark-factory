"""Builders for tests of the retirement citation gates.

``delete_memory`` and ``consolidate_memories`` refuse to retire a memory that
live task metadata or a live reconciliation finding still cites. Their tests
need the same doubles: a task record, a task interceptor and a memory service
whose awaited children are declared AsyncMocks (required by
``tests/test_check_bare_magicmock_config.py`` and
``tests/test_check_asyncmock_assertion_style.py``).

Lives outside conftest.py, under a module name unique across subprojects, for
the reason ``_ast_guard`` records.
"""

from typing import Any
from unittest.mock import AsyncMock, MagicMock

from fused_memory.memory_metadata import ParentHasChildrenError
from fused_memory.reconciliation.recon_ledger import ReconLedgerStore
from fused_memory.services.memory_service import DescendantScan


def task_record(task_id: str, status: str, metadata: dict[str, Any]) -> dict[str, Any]:
    return {'id': task_id, 'status': status, 'title': f'task {task_id}', 'metadata': metadata}


def make_task_interceptor(
    tasks: list[dict[str, Any]], update_result: dict[str, Any] | None = None
) -> MagicMock:
    """A task interceptor whose tree read returns *tasks* and whose writes succeed."""
    interceptor = MagicMock()
    interceptor.get_tasks = AsyncMock(return_value={'tasks': tasks})
    interceptor.update_task = AsyncMock(
        return_value=update_result if update_result is not None else {'success': True},
    )
    return interceptor


def tombstone_ledger() -> MagicMock:
    """A ``ReconLedgerStore`` double whose tombstone writes all succeed."""
    ledger = MagicMock(spec=ReconLedgerStore)
    ledger.upsert = AsyncMock(return_value=None)
    ledger.upsert_many = AsyncMock(return_value=None)
    return ledger


def make_delete_service(
    *,
    deleted_id: str,
    resolvable: tuple[str, ...] = (),
    descendants: tuple[str, ...] | list[str] = (),
    truncated: bool = False,
    children: tuple[str, ...] = (),
    missing: tuple[str, ...] = (),
    recon_ledger: Any = None,
) -> AsyncMock:
    """A MemoryService for ``delete_memory``, which reports deleting *deleted_id*.

    - ``get_memory_by_id`` returns the full record for a *resolvable* id and
      ``None`` on a genuine miss, as the real Mem0 point read does.
    - ``list_descendant_ids`` is the read-only enumeration the cascade
      pre-flight gates on: *descendants*, deepest-first, and whether that
      answer is complete.
    - ``refuse_if_children`` raises when *children* is non-empty, the
      non-cascade counterpart the tool asks before a gate can mutate.
    - ``memory_exists`` answers False for the ids in *missing*.
    - ``recon_ledger`` is *recon_ledger*: with the default ``None`` a
      confirmed delete writes no tombstone; pass ``tombstone_ledger()`` for
      one that records every tombstone.
    """
    svc = AsyncMock()
    svc.recon_ledger = recon_ledger
    svc.delete_memory = AsyncMock(
        return_value={'status': 'deleted', 'store': 'mem0', 'id': deleted_id},
    )

    async def _get(project_id, memory_id):
        if memory_id in resolvable:
            return {'id': memory_id, 'content': 'surviving canonical advice', 'metadata': {}}
        return None

    async def _refuse_if_children(memory_id, *, project_id):
        if children:
            raise ParentHasChildrenError(parent_id=memory_id, child_ids=list(children))

    async def _exists(memory_id, *, store, project_id):
        return memory_id not in missing

    svc.get_memory_by_id = AsyncMock(side_effect=_get)
    svc.list_descendant_ids = AsyncMock(
        return_value=DescendantScan(ids=list(descendants), truncated=truncated),
    )
    svc.refuse_if_children = AsyncMock(side_effect=_refuse_if_children)
    svc.memory_exists = AsyncMock(side_effect=_exists)
    return svc
