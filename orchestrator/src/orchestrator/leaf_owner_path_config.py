"""The ``leaf_owner_path:`` config group: the leaf-owner execution path switch and its trial arms (task 5372)."""

from __future__ import annotations

from enum import StrEnum

from pydantic import BaseModel, ConfigDict, Field

__all__ = ['LeafOwnerPathConfig', 'TrialArms']


class TrialArms(StrEnum):
    """How a task that declares ``execution_path: leaf_owner`` is assigned a trial arm; each member IS the YAML value."""

    OFF = 'off'
    TASK_ID_PARITY = 'task_id_parity'


class LeafOwnerPathConfig(BaseModel):
    """Knobs for the LEAF_OWNER single-session path, selected by orchestrator/execution_path.py."""

    model_config = ConfigDict(extra='forbid', frozen=True)

    enabled: bool = Field(
        default=True,
        description=(
            'When false no task takes the leaf-owner path, whatever it declares; '
            'the trial pre-registration is docs/leaf-owner-trial.md.'
        ),
    )
    trial_arms: TrialArms = Field(
        default=TrialArms.OFF,
        description=(
            'off: every task declaring execution_path=leaf_owner takes the path. '
            'task_id_parity: even task ids take it and odd ids run the full pipeline '
            'as the control arm (docs/leaf-owner-trial.md).'
        ),
    )
