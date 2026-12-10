"""The implementer shape's shadow runner: production's accepted plan, re-run by a candidate in its own worktree.

Implements ``shadow_eval.ShadowRunner`` (``plans/live-shadow-eval-prd.md``,
task 5388). A cell is prepared as a detached eval worktree at the cell's base
with its fixture beside it in a directory of the cell's own, run through
``run_shadow_eval``, and released by removing that whole directory. The runner holds no state between calls and none shared across
cells, so any number of cells run at once.

Waiting on a usage cap belongs to the borrowed gate and
``invoke_with_cap_retry``. The runner only reports how the run ended: a cell
that spent the cap-wait sanity bound, or that its provider refused on a limit,
is excluded rather than scored. A subscription cell is charged the credits of
its candidate's own tokens, and ends ``credits_exhausted`` when its plan's
classifier reads the refusal of its last candidate invocation as exhaustion (``evals/credit_exhaustion.py``).
"""

from __future__ import annotations

import copy
import json
import logging
import math
from collections.abc import Callable, Mapping
from datetime import datetime
from pathlib import Path
from types import MappingProxyType
from typing import Any

from shared.cli_invoke import DEFAULT_CAP_WAIT_SANITY_SECS
from shared.usage_gate import UsageGate

from orchestrator.agents.roles import IMPLEMENTER
from orchestrator.agents.token_pricing import TokenUsage
from orchestrator.config import OrchestratorConfig
from orchestrator.evals.configs import EvalConfig
from orchestrator.evals.credit_exhaustion import exhausting_refusal
from orchestrator.evals.credits import credits_for_usage
from orchestrator.evals.live_fixture import build_live_fixture, live_verify_commands
from orchestrator.evals.metrics import EvalMetrics, ProviderRefusalRecord, reached_done
from orchestrator.evals.outcome import EvalOutcome
from orchestrator.evals.results import EvalResult, ResultStore
from orchestrator.evals.shadow_invocation import run_shadow_eval
from orchestrator.evals.snapshots import (
    cleanup_eval_worktree,
    create_eval_worktree,
    eval_worktree_root,
)
from orchestrator.shadow_eval import CellRequest, CellRunOutcome, RunEnd
from orchestrator.shadow_types import CostBasis, ShadowShape
from orchestrator.time_sources import resolve_wall_time_source
from orchestrator.tree_removal import remove_tree

__all__ = [
    'SHADOW_CELL_CEILING_MINUTES',
    'ImplementerShadowRunner',
    'ProductionPlanMissing',
    'ShapeNotWired',
    'cell_fixture_path',
    'charged_credits',
    'fresh_plan',
    'open_cell_worktree',
    'release_cell',
]

logger = logging.getLogger(__name__)

SHADOW_CELL_CEILING_MINUTES = math.ceil(DEFAULT_CAP_WAIT_SANITY_SECS / 60)
"""A cell's wall-clock ceiling: never shorter than a cap wait the gate may legitimately sit out (task 11768 replaces it)."""

_FIXTURE_NAME = 'fixture.json'
_WORKTREE_GLOB = 'run-*'
_PLAN_ITEM_KINDS = ('prerequisites', 'steps')
_EXECUTION_RECORDS = ('deviations',)
"""Per-item records production appends while executing (``artifacts.py::TaskArtifacts.append_step_deviation``)."""

_RUN_ENDS: Mapping[str, RunEnd] = MappingProxyType({
    EvalOutcome.CAP_PATIENCE_SPENT: RunEnd.USAGE_CAP,
    EvalOutcome.PROVIDER_LIMIT: RunEnd.PROVIDER_LIMIT,
})
"""The eval outcomes that say nothing of the candidate; every other outcome is a completed run."""


class ShapeNotWired(ValueError):
    """The cell's shape is not the one shape *runner* runs."""

    def __init__(self, runner: str, wired: ShadowShape, shape: ShadowShape) -> None:
        super().__init__(f'{runner} runs the {wired.value} shape only (got {shape.value!r})')
        self.shape = shape


class ProductionPlanMissing(LookupError):
    """Production had no plan for the task at the PLAN -> EXECUTE edge, so there is nothing to re-run."""

    def __init__(self, task_id: str) -> None:
        super().__init__(f'production had no plan for task {task_id!r} at the PLAN -> EXECUTE edge')
        self.task_id = task_id


def fresh_plan(plan: Mapping[str, Any]) -> dict:
    """A copy of *plan* as accepted: every prerequisite and step pending, uncommitted and free of execution records."""
    fresh = copy.deepcopy(dict(plan))
    for kind in _PLAN_ITEM_KINDS:
        for item in fresh.get(kind) or []:
            item['status'] = 'pending'
            item['commit'] = None
            for record in _EXECUTION_RECORDS:
                item.pop(record, None)
    return fresh


def cell_fixture_path(worktree: Path) -> Path:
    """Where a prepared cell's fixture sits: beside its worktree, in the cell's own directory."""
    return worktree.parent / _FIXTURE_NAME


def _worktrees_in(cell_directory: Path) -> list[Path]:
    return [path for path in cell_directory.glob(_WORKTREE_GLOB) if path.is_dir()]


async def _remove_cell(project_root: Path, cell_directory: Path) -> None:
    """Remove the cell's worktree, if one was cut, then its directory, fixture included.

    When git refuses to let the worktree go, the directory is left whole, so
    the worktree, its registration and its fixture stay coherent for a later
    ``git worktree remove``.
    """
    for worktree in _worktrees_in(cell_directory):
        await cleanup_eval_worktree(project_root, worktree)
    if _worktrees_in(cell_directory):
        return
    await remove_tree(cell_directory, ignore_errors=True)


async def open_cell_worktree(project_root: Path, fixture: dict, base_sha: str) -> Path:
    """A detached eval worktree at *base_sha* with *fixture* beside it; nothing is left behind on a raise."""
    try:
        worktree, _run_id = await create_eval_worktree(project_root, fixture['id'], base_sha)
        cell_fixture_path(worktree).write_text(json.dumps(fixture, indent=2))
    except Exception:
        await _remove_cell(project_root, eval_worktree_root(project_root) / fixture['id'])
        raise
    return worktree


async def release_cell(project_root: Path, worktree: Path) -> None:
    """Remove a prepared cell: its worktree, the meta root beside it and its fixture."""
    await _remove_cell(project_root, worktree.parent)


def _served_model(metrics: EvalMetrics) -> str | None:
    """The model the provider reported serving the implementer, None when no dispatch observed one."""
    records = (metrics.dispatched_models or {}).get(IMPLEMENTER.name, [])
    return next((record['served_model_id'] for record in records if record['served_model_id']), None)


def _run_end(
    outcome: str, metrics: EvalMetrics, candidate: EvalConfig,
) -> tuple[RunEnd, ProviderRefusalRecord | None]:
    """How the run ended, with the refusal that ended it CREDITS_EXHAUSTED (None for any other end)."""
    if outcome == EvalOutcome.CAP_PATIENCE_SPENT:
        return RunEnd.USAGE_CAP, None
    if not reached_done(outcome):
        refusal = exhausting_refusal(candidate.model, metrics.candidate_refusals or ())
        if refusal is not None:
            return RunEnd.CREDITS_EXHAUSTED, refusal
    return _RUN_ENDS.get(outcome, RunEnd.COMPLETED), None


def _candidate_tokens(metrics: EvalMetrics) -> TokenUsage | None:
    """The candidate implementer's own tokens, None when the run recorded none."""
    usage = metrics.candidate_usage
    if usage is None:
        return None
    return TokenUsage(
        input_tokens=usage['input_tokens'], output_tokens=usage['output_tokens'],
        cache_read_tokens=usage['cache_read_tokens'], cache_create_tokens=usage['cache_create_tokens'],
    )


def charged_credits(
    request: CellRequest, tokens: TokenUsage | None, started_at: datetime, ended_at: datetime,
) -> float:
    """The credits the candidate's own *tokens* cost on its plan; 0.0 for a metered cell."""
    cell_id = request.cell.cell_id
    if request.cell.cost_basis is not CostBasis.SUBSCRIPTION:
        return 0.0
    if tokens is None:
        logger.warning(f'Shadow cell {cell_id}: no candidate usage recorded, its credits are unmeasured (0.0)')
        return 0.0
    model = request.candidate.model
    charge = credits_for_usage(model, tokens, started_at=started_at, ended_at=ended_at)
    logger.info(
        f'Shadow cell {cell_id}: {model} charged {charge.credits} credits at coefficient {charge.coefficient}'
    )
    return charge.credits


def _log_exhaustion(request: CellRequest, refusal: ProviderRefusalRecord, result_path: Path) -> None:
    logger.warning(
        f'Shadow cell {request.cell.cell_id}: {request.candidate.model} plan read as credits_exhausted '
        f'from its {refusal["role"]} refusal, HTTP {refusal["status"]}: {refusal["message"]} (result {result_path})'
    )


def _run_outcome(
    request: CellRequest, result: EvalResult, results: ResultStore, started_at: datetime, ended_at: datetime,
) -> CellRunOutcome:
    metrics = EvalMetrics.from_dict(result.metrics)
    end, exhausting = _run_end(result.outcome, metrics, request.candidate)
    result_path = results.path_for(result)
    if exhausting is not None:
        _log_exhaustion(request, exhausting, result_path)
    return CellRunOutcome(
        end=end,
        metrics=metrics,
        result_path=result_path,
        cost_usd=metrics.cost_usd,
        cost_credits=charged_credits(request, _candidate_tokens(metrics), started_at, ended_at),
        served_model=_served_model(metrics),
    )


class ImplementerShadowRunner:
    """Runs an implementer-shape cell: the candidate executes production's plan from the task's base."""

    def __init__(
        self,
        base_config: OrchestratorConfig,
        *,
        usage_gate: UsageGate | None,
        results: ResultStore,
        verify_commands: Callable[[str], dict[str, str]] = live_verify_commands,
        clock: Callable[[], datetime] | None = None,
    ) -> None:
        self._clock = resolve_wall_time_source(clock)
        self._base_config = base_config
        self._usage_gate = usage_gate
        self._results = results
        self._verify_commands = verify_commands

    async def prepare(self, request: CellRequest) -> Path:
        fixture = self._fixture(request)
        return await open_cell_worktree(self._base_config.project_root, fixture, request.cell.base_sha)

    def _fixture(self, request: CellRequest) -> dict:
        """The cell's fixture, its plan the one the request carries, reopened and owned by the fixture id."""
        cell = request.cell
        if cell.shape is not ShadowShape.IMPLEMENTER:
            raise ShapeNotWired(type(self).__name__, ShadowShape.IMPLEMENTER, cell.shape)
        plan = request.plan
        if plan is None:
            raise ProductionPlanMissing(cell.task_id)
        fixture = build_live_fixture(
            request.task,
            base_sha=cell.base_sha,
            project_root=self._base_config.project_root,
            plan=fresh_plan(plan),
            verify_commands=self._verify_commands(cell.project_id),
            shape=cell.shape,
            cell_id=cell.cell_id,
        )
        # The workflow re-plans live from an initial plan owned by another task id.
        return {**fixture, 'plan': {**fixture['plan'], 'task_id': fixture['id']}}

    async def run(self, request: CellRequest, worktree: Path) -> CellRunOutcome:
        started_at = self._clock()
        result = await run_shadow_eval(
            cell_fixture_path(worktree),
            request.candidate,
            self._base_config,
            worktree_path=worktree,
            usage_gate=self._usage_gate,
            store=self._results,
            timeout_override=SHADOW_CELL_CEILING_MINUTES,
        )
        return _run_outcome(request, result, self._results, started_at, self._clock())

    async def release(self, request: CellRequest, worktree: Path) -> None:
        await release_cell(self._base_config.project_root, worktree)
