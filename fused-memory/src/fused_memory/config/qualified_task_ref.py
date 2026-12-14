"""A task id qualified by its project, so config can validate and liveness-check it.

A bare number is never resolved against another project's store, where the same number names a different task.
"""

from __future__ import annotations

from pydantic import BaseModel, ConfigDict, Field, field_validator

from fused_memory.utils.validation import (
    PathShapedProjectIdError,
    canonicalize_project_id,
    validate_project_id,
)


class QualifiedTaskRef(BaseModel):
    """One task in one project's task store, rendered as 'project_id:N'."""

    model_config = ConfigDict(extra='forbid', frozen=True)

    project_id: str
    task_id: int = Field(ge=1, strict=True)

    @field_validator('project_id')
    @classmethod
    def _require_canonical_project_id(cls, value: str) -> str:
        if err := validate_project_id(value):
            raise ValueError(err['error'])
        try:
            canonical = canonicalize_project_id(value)
        except PathShapedProjectIdError as exc:
            raise ValueError(str(exc)) from exc
        if canonical != value:
            raise ValueError(
                f'project_id {value!r} is not canonical; write {canonical!r} '
                '(the rule is shared.project_id.normalize_project_id).'
            )
        return value

    @property
    def qualified_id(self) -> str:
        return f'{self.project_id}:{self.task_id}'
