"""Which vector containers the embedder width guard and the C0 scope enumerator treat as in scope.

The classification rule itself lives in ``fused_memory/embedder/scope.py``; this module only
carries its operator-set inputs. Pydantic and the stdlib only.
"""

from __future__ import annotations

from fnmatch import fnmatchcase

from pydantic import BaseModel, ConfigDict, Field, field_validator

from fused_memory.utils.validation import canonicalize_project_id


class ExcludedContainerPattern(BaseModel):
    """A glob over whole container names (a graph or a Qdrant collection) that is out of scope, and why."""

    model_config = ConfigDict(frozen=True)

    pattern: str = Field(min_length=1, description='fnmatch glob matched against a whole container name.')
    reason: str = Field(min_length=1, description='Why containers matching the pattern are not re-embedded.')

    def matches(self, name: str) -> bool:
        return fnmatchcase(name, self.pattern)


class EmbedderScopeConfig(BaseModel):
    """Operator inputs to embedder scope: extra in-scope projects and excluded container patterns.

    Restart-only: absent from ``config/reload.py::RELOADABLE_FIELDS``, because the width guard
    captures its rules once, at construction or on its first gated use.
    """

    extra_projects: list[str] = Field(
        default_factory=list,
        description='Project ids whose graphs are in scope though no registry root declares them.',
    )
    excluded: list[ExcludedContainerPattern] = Field(
        default_factory=list,
        description='Container patterns that are out of scope, first match wins.',
    )

    @field_validator('extra_projects')
    @classmethod
    def _canonicalize_extra_projects(cls, value: list[str]) -> list[str]:
        return [canonicalize_project_id(project_id) for project_id in value]

    def exclusion_for(self, name: str) -> ExcludedContainerPattern | None:
        return next((entry for entry in self.excluded if entry.matches(name)), None)
