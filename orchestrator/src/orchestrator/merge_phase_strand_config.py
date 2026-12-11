"""The ``merge_phase_strand`` config file: the knobs of the merge-phase strand sweep (task 4589)."""
from __future__ import annotations

from pydantic import BaseModel, Field


class MergePhaseStrandConfig(BaseModel):
    """Knobs for ``orchestrator/src/orchestrator/merge_phase_strand.py::MergePhaseStrandSweep``, read on every pass."""

    enabled: bool = Field(
        default=True,
        description='Kill switch: False makes every stranded-reconcile pass skip the merge-phase strand sweep.',
    )
    threshold_secs: float = Field(
        default=1800.0, gt=0,
        description=(
            'Seconds a live workflow may hold the pre-enqueue merge-phase stamp before it is recovered. '
            'Measured basis: OPERATIONS.md §"A merge phase stranded before enqueue '
            '(`merge_phase_stranded`, task 4589)".'
        ),
    )
