"""The ``merge_evidence`` config file: scanning and its member command, batch caps, batch-state checkpoints and the batch rule's rates."""
from __future__ import annotations

import shlex
from typing import Literal

from pydantic import BaseModel, Field, field_validator

ScanMode = Literal['off', 'on', 'auto']

_MEMBER_PLACEHOLDER = '{member}'


class MergeEvidenceConfig(BaseModel):
    """What the lane does with the evidence of a red batch (plans/merge-pool-batches-prd.md 6.7).

    Every leaf is hot: each reader reads it when it acts.
    """

    scan: ScanMode = Field(
        default='off',
        description="Whether a red batch is scanned for its culprit; read by task sigma2's scan queue.",
    )
    scan_max_tree_cost: float = Field(
        default=0.4, gt=0,
        description="Under 'auto', scanning stays on while a scanned tree costs at most this share of a verify; task sigma2.",
    )
    scan_concurrency: int = Field(
        default=4, ge=1,
        description='Member trees one scan runs side by side; task sigma2.',
    )
    scan_queue_max: int = Field(
        default=4, ge=0,
        description='Scans that may wait before a red batch takes the fallback instead; task sigma2.',
    )
    scan_tree_budget_secs: float = Field(
        default=600, gt=0,
        description="Seconds one scanned tree may take before the supervisor abandons the scan; task sigma2.",
    )
    scan_member_command: str | None = Field(
        default=None,
        description=(
            "Shell command that runs one named member of the project's run-all suite in a scanned tree, "
            'where {member} stands unquoted for its name, e.g. "ONLY={member} bash suite/run_all.sh". '
            'It must run only that member and write the run-all records to the verify event channel. '
            'Unset, a red that names only members takes the fallback.'
        ),
    )
    max_fresh: int = Field(
        default=12, ge=1,
        description='Most new members in one batch; read by the batch rule (tasks beta1/beta2).',
    )
    max_total: int = Field(
        default=24, ge=1,
        description='Most members in one batch; read by the batch rule (tasks beta1/beta2).',
    )
    checkpoint_every: int = Field(
        default=50, ge=1, le=1000,
        description='Batch-state changes between two checkpoint rows; read by merge_lane/batch_state.py::BatchState.',
    )
    fit_rates: bool = Field(
        default=True,
        description='Whether the batch rule fits its rates to the outcome rows; false keeps the start_* rates (tasks beta1/beta2).',
    )
    rate_prior_weight: int = Field(
        default=20, ge=1,
        description='Trials after which a fitted rate is halfway from its start to the rows (tasks beta1/beta2).',
    )
    start_defect_rate: float = Field(
        default=0.14, ge=0, lt=1,
        description='The starting chance a new request is defective (tasks beta1/beta2).',
    )
    start_cleared_defect_rate: float = Field(
        default=0.01, ge=0, lt=1,
        description='The starting chance a cleared request is defective (tasks beta1/beta2).',
    )
    start_unscannable_share: float = Field(
        default=0.15, ge=0, lt=1,
        description='The starting share of red batches that end in the fallback while scanning is on (tasks beta1/beta2).',
    )
    start_scan_tree_cost: float = Field(
        default=0.05, gt=0,
        description='The starting cost of one scanned tree, as a share of a verify (tasks beta1/beta2).',
    )

    @field_validator('scan_member_command')
    @classmethod
    def _names_its_member(cls, command: str | None) -> str | None:
        if command is not None and _MEMBER_PLACEHOLDER not in command:
            raise ValueError(f'must hold {_MEMBER_PLACEHOLDER}, or it runs the same thing for every member')
        return command

    @property
    def scans_members(self) -> bool:
        return self.scan_member_command is not None

    def member_command(self, member: str) -> str | None:
        """The shell command that runs only ``member``; None when the project configures none."""
        if self.scan_member_command is None:
            return None
        return self.scan_member_command.replace(_MEMBER_PLACEHOLDER, shlex.quote(member))
