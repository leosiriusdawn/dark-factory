"""How a merge verify chooses between the workstation and the remote verify hosts."""
from __future__ import annotations

from dataclasses import dataclass
from typing import Literal


@dataclass(frozen=True)
class LocalLastResort:
    """The workstation verifies only once every remote has been out of reach for *after_secs*."""

    after_secs: float


MergeHostPolicy = Literal['prefer_local', 'prefer_remote'] | LocalLastResort
