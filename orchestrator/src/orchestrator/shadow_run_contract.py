"""The typed boundary of one shadow cell's run (plans/live-shadow-eval-prd.md C2).

What a runner is handed (``CellRequest``), what it reports
(``CellRunOutcome``), and the cell successor that report maps to
(``run_end_change``). The coordinator (``shadow_eval.py::ShadowCoordinator``)
and every runner meet here, so neither imports the other.
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from datetime import datetime
from enum import StrEnum
from pathlib import Path
from types import MappingProxyType
from typing import Protocol

from orchestrator.evals.configs import EvalConfig
from orchestrator.evals.metrics import EvalMetrics
from orchestrator.event_store import ShadowSkipReason
from orchestrator.run_store import LOST_TO_RESTARTS_REASON, CellChange, ShadowCell
from orchestrator.shadow_steward import StewardCellResult
from orchestrator.shadow_types import ShadowCellState, ShadowSubject
from orchestrator.workflow_types import StewardL0

__all__ = [
    'CellEndReason',
    'CellRequest',
    'CellRunOutcome',
    'RunEnd',
    'ShadowRunner',
    'run_end_change',
    'runner_raised_reason',
]


class RunEnd(StrEnum):
    """How a cell's run ended, as its runner reports it."""

    COMPLETED = 'completed'
    USAGE_CAP = 'usage_cap'
    CREDITS_EXHAUSTED = 'credits_exhausted'
    PROVIDER_LIMIT = 'provider_limit'
    STUCK = 'stuck'
    CHATGPT_LOGIN_ABSENT = 'chatgpt_login_absent'


class CellEndReason(StrEnum):
    """The ``shadow_cells.reason`` of a cell that ended without settling (C1)."""

    SETTLE_DEADLINE = 'settle_deadline'
    USAGE_CAP = 'usage_cap'
    CREDITS_EXHAUSTED = ShadowSkipReason.CREDITS_EXHAUSTED.value
    PROVIDER_LIMIT = 'provider_limit'
    RUNNER_RAISED = 'runner_raised'
    STUCK = 'stuck'
    LOST_TO_RESTARTS = LOST_TO_RESTARTS_REASON
    CHATGPT_LOGIN_ABSENT = 'chatgpt_login_absent'


def runner_raised_reason(exc: BaseException) -> str:
    """The one builder of a failed cell's exception-class reason."""
    return f'{CellEndReason.RUNNER_RAISED.value}:{type(exc).__name__}'


@dataclass(frozen=True)
class CellRunOutcome:
    """What a runner reports when a cell's run ends; a completed run has its result.

    A completed run carries exactly one measurement: ``metrics`` for a phase
    cell, ``steward`` for a steward cell. ``served_model`` is the model string
    the provider (or harness) reported for the role under test, ``None`` when
    the run could not observe it. ``tip_sha`` is the workflow cell's kept final
    tip (``evals/shadow_cell.py::keep_cell_tip``), ``None`` when none was kept.
    """

    end: RunEnd
    metrics: EvalMetrics | None = None
    result_path: Path | None = None
    cost_usd: float = 0.0
    cost_credits: float = 0.0
    plan: dict | None = None
    served_model: str | None = None
    steward: StewardCellResult | None = None
    tip_sha: str | None = None

    def __post_init__(self) -> None:
        if self.end is not RunEnd.COMPLETED:
            return
        measurements = (self.metrics is not None) + (self.steward is not None)
        if measurements != 1 or self.result_path is None:
            raise ValueError(
                f'CellRunOutcome: a completed run carries its metrics (or, for a steward cell, '
                f'its steward result instead) and result_path '
                f'(got metrics={self.metrics!r}, steward={self.steward!r}, '
                f'result_path={self.result_path!r})'
            )


@dataclass(frozen=True)
class CellRequest:
    """Everything a runner needs for one cell.

    ``task`` is the production task record the cell shadows. ``plan`` is the
    plan the cell executes: production's plan as it stood at the PLAN ->
    EXECUTE edge for an implementer cell, the candidate's plan for a
    consequence leg 2, and ``None`` otherwise. ``steward`` is the L0 a steward
    cell shadows.
    """

    cell: ShadowCell
    task: dict
    candidate: EvalConfig
    plan: dict | None = None
    steward: StewardL0 | None = None

    def __post_init__(self) -> None:
        shadows_l0 = self.cell.shape.subject is ShadowSubject.L0
        if shadows_l0 is (self.steward is None):
            raise ValueError(
                f'CellRequest: a cell carries its L0 iff its shape shadows one '
                f'(cell {self.cell.cell_id} is {self.cell.shape.value!r}, steward={self.steward!r})'
            )


class ShadowRunner(Protocol):
    """A prepared worktree, a run in it, and its release, so every C1 state is real.

    ``release`` is called exactly once for every worktree ``prepare``
    returned, once the coordinator is done with it, whatever became of the
    cell: completed, capped, raised, lost to another writer or cancelled.
    """

    async def prepare(self, request: CellRequest) -> Path: ...

    async def run(self, request: CellRequest, worktree: Path) -> CellRunOutcome: ...

    async def release(self, request: CellRequest, worktree: Path) -> None: ...


_CAP_REASONS: Mapping[RunEnd, CellEndReason] = MappingProxyType({
    RunEnd.USAGE_CAP: CellEndReason.USAGE_CAP,
    RunEnd.CREDITS_EXHAUSTED: CellEndReason.CREDITS_EXHAUSTED,
    RunEnd.PROVIDER_LIMIT: CellEndReason.PROVIDER_LIMIT,
    RunEnd.STUCK: CellEndReason.STUCK,
    RunEnd.CHATGPT_LOGIN_ABSENT: CellEndReason.CHATGPT_LOGIN_ABSENT,
})


def run_end_change(outcome: CellRunOutcome, at: datetime) -> CellChange:
    """The one mapping from a run's outcome to the running cell's successor."""
    if outcome.end is RunEnd.COMPLETED:
        return CellChange(
            ShadowCellState.AWAITING_REFERENCE,
            at,
            result_path=outcome.result_path,
            cost_usd=outcome.cost_usd,
            cost_credits=outcome.cost_credits,
            served_model=outcome.served_model,
            tip_sha=outcome.tip_sha,
        )
    return CellChange(
        ShadowCellState.CAP_EXCLUDED,
        at,
        reason=_CAP_REASONS[outcome.end].value,
        cost_usd=outcome.cost_usd,
        cost_credits=outcome.cost_credits,
        served_model=outcome.served_model,
        tip_sha=outcome.tip_sha,
    )
