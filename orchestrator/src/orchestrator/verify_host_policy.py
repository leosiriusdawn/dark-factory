"""How a merge verify chooses between the workstation and the remote verify hosts."""
from __future__ import annotations

from dataclasses import dataclass
from typing import Literal, assert_never

from orchestrator.config import OrchestratorConfig


@dataclass(frozen=True)
class LocalLastResort:
    """The workstation verifies only once every remote has been out of reach for *after_secs*."""

    after_secs: float


MergeHostPolicy = Literal['prefer_local', 'prefer_remote'] | LocalLastResort


def merge_host_policy(config: OrchestratorConfig) -> MergeHostPolicy:
    """*config*'s host policy as it stands now.

    Ask again for every decision: a config reload changes *config* in place.
    """
    match config.verify_host_policy:
        case 'prefer_local' | 'prefer_remote' as ordering:
            return ordering
        case 'local_last_resort':
            return LocalLastResort(after_secs=config.verify_host_local_last_resort_after_secs)
        case unknown:
            assert_never(unknown)
