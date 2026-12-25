"""The scope reconcile's backend-only ``metadata.files`` persist, for workflow tests.

``Scheduler.handle_blast_radius_expansion(persist_files=...)`` writes a refined
``metadata.files`` to the backend, while the running workflow's in-memory
metadata keeps the dispatch-time list. A test that checks a metadata writer
does not revert that scope stages the divergence with
:func:`persist_files_backend_only` on a ``FakeMetadataBackend``.
"""

from __future__ import annotations

from _workflow_helpers import FakeMetadataBackend

from orchestrator.module_charter import derive_modules


async def persist_files_backend_only(
    backend: FakeMetadataBackend,
    task_id: str,
    *,
    dispatch_files: list[str],
    persisted_files: list[str],
) -> None:
    """Persist *persisted_files* as *task_id*'s ``metadata.files`` on *backend*
    alone, as the scope reconcile does when it refines *dispatch_files*."""
    await backend.handle_blast_radius_expansion(
        task_id,
        derive_modules(dispatch_files, backend.lock_depth),
        derive_modules(persisted_files, backend.lock_depth),
        persist_files=persisted_files,
    )
