"""The ``merge_verify_progress`` config block: the margins the lane timing budgets add to the merge-verify budget."""
from __future__ import annotations

from pydantic import BaseModel, ConfigDict, Field


class MergeVerifyProgressConfig(BaseModel):
    """Inputs to ``orchestrator/src/orchestrator/verify_budget.py::derive_lane_timing``.

    Restart-only: the merge worker derives its lane timing budgets once, at start.
    """

    model_config = ConfigDict(frozen=True)

    no_progress_budget_secs: float | None = Field(
        default=None, gt=0,
        description=(
            'Pins the in-flight verify no-progress budget. Unset, it is the '
            'merge-verify authorised budget plus no_progress_margin_secs.'
        ),
    )
    probe_interval_secs: float = Field(
        default=60.0, gt=0,
        description='How often an in-flight verify is probed for progress.',
    )
    no_progress_margin_secs: float = Field(
        default=600.0, ge=0,
        description='Added to the authorised budget when no_progress_budget_secs is unset.',
    )
    worktree_grace_margin_secs: float = Field(
        default=1800.0, ge=0,
        description='Added to the authorised budget: the age past which an unowned merge worktree is reported.',
    )
    reap_margin_secs: float = Field(
        default=3600.0, ge=0,
        description='Added to twice the authorised budget: the age past which the periodic sweep reaps it.',
    )
