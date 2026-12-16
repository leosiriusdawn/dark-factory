"""Which task-metadata markers make a task a holder, beyond the built-in follow-up holder.

The protection rule itself lives in ``fused_memory/middleware/followup_hold.py``; this module
only carries its operator-set inputs. Pydantic, the stdlib and ``shared`` only. See
docs/task-authoring.md §3.4.
"""

from __future__ import annotations

import re
from typing import Final

from pydantic import BaseModel, ConfigDict, Field, field_validator
from shared.followup_hold_records import FOLLOWUP_HOLD_METADATA_KEY

__all__ = ['HoldersConfig']

_KEY_PATTERN: Final = re.compile(r'[A-Za-z0-9_][A-Za-z0-9_-]*')
_RESERVED_MARKERS: Final = frozenset({FOLLOWUP_HOLD_METADATA_KEY, 'deferred_watch', 'trigger_met'})


def _metadata_key(value: str, *, what: str) -> str:
    if not _KEY_PATTERN.fullmatch(value):
        raise ValueError(f'{what} {value!r} is not a metadata key: it must match {_KEY_PATTERN.pattern}')
    return value


class HoldersConfig(BaseModel):
    """Registered holder markers (docs/task-authoring.md §3.4).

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
            'an edge onto it. followup_holder is built in and need not be listed.'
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
        return value
