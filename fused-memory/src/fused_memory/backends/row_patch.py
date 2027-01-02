"""The input and the refusal of a write unit that patches several task rows at once.

Written by ``sqlite_task_backend.py::SqliteTaskBackend.apply_row_patches``, and by its
``set_status_and_stamp_audit`` ahead of that call's own row.
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass, field
from typing import Any, ClassVar

from shared.mcp_envelope import McpErrorType

from fused_memory.backends.task_backend_errors import TASKMASTER_TOOL_ERROR, TaskmasterError


@dataclass(frozen=True)
class RowPatch:
    """One row's part of the unit; every field left at its default changes nothing.

    ``metadata`` is merged and ``clear_keys`` are removed after it. ``drop_edges`` names the
    dependencies to drop, one already absent being no error. ``details`` replaces the text whole.
    ``status`` lands with ``audit_fields`` merged beside it, which may carry what ``metadata`` may
    not: ``done_provenance`` and the like.
    """

    task_id: int
    metadata: Mapping[str, Any] = field(default_factory=dict)
    clear_keys: frozenset[str] = frozenset()
    drop_edges: frozenset[int] = frozenset()
    details: str | None = None
    status: str | None = None
    audit_fields: Mapping[str, Any] = field(default_factory=dict)

    def __post_init__(self) -> None:
        if self.audit_fields and self.status is None:
            raise ValueError(f'the patch of task {self.task_id} carries audit_fields but lands no status')


class RowPatchError(TaskmasterError):
    """One row of the unit could not be patched, so no row of it was written; ``__cause__`` says why."""

    error_type: ClassVar[McpErrorType] = McpErrorType.ROW_PATCH

    def __init__(self, task_id: int, cause: Exception) -> None:
        self.task_id = task_id
        super().__init__(TASKMASTER_TOOL_ERROR, f'task {task_id} was not patched: {cause}')
