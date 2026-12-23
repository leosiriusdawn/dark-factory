"""The ``merge_evidence`` config file: scanning, batch caps, batch-state checkpoints and the batch rule's rates."""
from __future__ import annotations

from typing import Literal

from pydantic import BaseModel, Field

ScanMode = Literal['off', 'on', 'auto']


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
