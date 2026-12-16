"""Which task-metadata markers make a task a holder, and which projects hold filings by path.

The protection rule lives in ``fused_memory/middleware/followup_hold.py`` and the path hold in
``fused_memory/middleware/path_hold.py``; this module only carries their operator-set inputs.
Pydantic, the stdlib, ``shared`` and the project-id normaliser only. See docs/task-authoring.md
§3.4.
"""

from __future__ import annotations

import re
from pathlib import PurePosixPath
from typing import Final

from pydantic import BaseModel, ConfigDict, Field, field_validator
from shared.followup_hold_records import FOLLOWUP_HOLD_METADATA_KEY, FOLLOWUP_HOLDER_METADATA_KEY
from shared.task_metadata import is_known_metadata_key

from fused_memory.utils.validation import canonicalize_project_id

__all__ = ['HoldersConfig', 'PathHoldConfig']

_KEY_PATTERN: Final = re.compile(r'[A-Za-z0-9_][A-Za-z0-9_-]*')
_RESERVED_MARKERS: Final = frozenset({FOLLOWUP_HOLD_METADATA_KEY, 'deferred_watch', 'trigger_met'})


def _metadata_key(value: str, *, what: str) -> str:
    if not _KEY_PATTERN.fullmatch(value):
        raise ValueError(f'{what} {value!r} is not a metadata key: it must match {_KEY_PATTERN.pattern}')
    return value


class PathHoldConfig(BaseModel):
    """One project's path hold: filings naming a listed path are born behind *holder* (docs/task-authoring.md §3.4)."""

    model_config = ConfigDict(frozen=True, extra='forbid')

    holder: int = Field(
        ge=1,
        description=(
            'RESTART-ONLY: the id of the holder task, in that project, a matching filing depends '
            'on. It must carry a registered marker (holders.markers), or every filing naming files '
            'in that project fails with path_hold_unavailable.'
        ),
    )
    paths_file: str = Field(
        description=(
            'RESTART-ONLY: a tracked TOML file in that project, relative to its root, whose '
            '`files` array lists repo-relative paths; a trailing slash names a directory. It is '
            'read on every filing that names files.'
        ),
    )
    release_key: str = Field(
        description=(
            'RESTART-ONLY: a task-metadata key whose truthy value exempts a filing from the hold.'
        ),
    )

    @field_validator('paths_file')
    @classmethod
    def _relative_posix_path(cls, value: str) -> str:
        path = PurePosixPath(value)
        if not value or path.is_absolute() or '..' in path.parts:
            raise ValueError(
                f'paths_file {value!r} must be a relative path inside the project, with no ".." part',
            )
        return value

    @field_validator('release_key')
    @classmethod
    def _release_key(cls, value: str) -> str:
        return _metadata_key(value, what='release_key')


class HoldersConfig(BaseModel):
    """Registered holder markers and per-project path holds (docs/task-authoring.md §3.4).

    Restart-only: absent from ``config/reload.py::RELOADABLE_FIELDS``. The interceptor reads it per
    call, but adding it to the reload allowlist is a separate decision.
    """

    model_config = ConfigDict(extra='forbid')

    markers: list[str] = Field(
        default_factory=list,
        description=(
            'RESTART-ONLY: task-metadata keys that, when present and non-null, make a task a '
            'registered holder with the follow-up holder\'s protection: set_task_status refuses '
            'done, cancelled and deferred without release_holder=True, update_task may not strip '
            'the marker or deferred_watch nor set trigger_met, and a machine caller may not drop '
            'an edge onto it. followup_holder is built in and need not be listed. A marker may '
            'not be followup_hold, deferred_watch, trigger_met or any other known task-metadata '
            'key (shared/task_metadata.py::is_known_metadata_key).'
        ),
    )
    path_holds: dict[str, PathHoldConfig] = Field(
        default_factory=dict,
        description=(
            'RESTART-ONLY: per-project path holds keyed by project_id. A filing in that project '
            'whose metadata.files names a path the rule\'s paths_file lists is created depending on '
            'the rule\'s holder, unless its release_key is truthy. Two keys naming one project '
            '(my-proj and my_proj) are refused.'
        ),
    )

    @field_validator('markers')
    @classmethod
    def _validate_markers(cls, value: list[str]) -> list[str]:
        for marker in value:
            _metadata_key(marker, what='holder marker')
            if marker in _RESERVED_MARKERS:
                raise ValueError(
                    f'holder marker {marker!r} is reserved: it is one of {sorted(_RESERVED_MARKERS)}',
                )
            if marker != FOLLOWUP_HOLDER_METADATA_KEY and is_known_metadata_key(marker):
                raise ValueError(
                    f'holder marker {marker!r} is a known task-metadata key (a typed field, registered '
                    f'submodel or blessed key; shared/task_metadata.py::is_known_metadata_key), so every '
                    f'task carrying it would become a protected holder. A marker must be a key of its own.',
                )
        return value

    @field_validator('path_holds')
    @classmethod
    def _canonicalize_path_hold_projects(cls, value: dict[str, PathHoldConfig]) -> dict[str, PathHoldConfig]:
        canonical: dict[str, PathHoldConfig] = {}
        spelled: dict[str, str] = {}
        for project_id, rule in value.items():
            key = canonicalize_project_id(project_id)
            if key in spelled:
                raise ValueError(
                    f'path_holds keys {spelled[key]!r} and {project_id!r} both name project {key!r}; '
                    f'keep one rule per project',
                )
            canonical[key], spelled[key] = rule, project_id
        return canonical
