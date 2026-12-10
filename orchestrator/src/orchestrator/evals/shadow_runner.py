"""The plan-executing shadow runners: the implementer shape and consequence leg 2.

The implementer shape re-runs production's accepted plan with the candidate
implementer; consequence leg 2 runs the candidate architect's plan with the
incumbent implementer. Each runs in its own worktree.

Both implement ``shadow_eval.ShadowRunner`` (``plans/live-shadow-eval-prd.md``,
tasks 5388 and 5390). A cell is prepared as a detached eval worktree at the
cell's base with its fixture beside it in a directory of the cell's own, run
through ``run_shadow_eval``, and released by removing that whole directory.
Neither runner holds state between calls or shares any across cells, so any
number of cells run at once.

Waiting on a usage cap belongs to the borrowed gate and
``invoke_with_cap_retry``. A runner only reports how the run ended: a cell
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
from collections.abc import Callable, Collection, Mapping
from datetime import datetime
from pathlib import Path
from types import MappingProxyType
from typing import Any

from shared.cli_invoke import DEFAULT_CAP_WAIT_SANITY_SECS
from shared.usage_gate import UsageGate

from orchestrator.agents.roles import IMPLEMENTER
from orchestrator.agents.token_pricing import TokenUsage
from orchestrator.config import OrchestratorConfig
from orchestrator.evals.configs import EvalConfig, get_config_by_name
from orchestrator.evals.credit_exhaustion import exhausting_refusal
from orchestrator.evals.credits import credits_for_usage
from orchestrator.evals.live_fixture import build_live_fixture, live_verify_commands
from orchestrator.evals.metrics import (
    EvalMetrics,
    ProviderRefusalRecord,
    RoleUnderTest,
    reached_done,
)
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
    'ConsequenceShadowRunner',
    'ImplementerShadowRunner',
    'IncumbentImplementerUnresolved',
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
    """The cell's shape is not among the shapes *runner* runs."""

    def __init__(self, runner: str, wired: Collection[ShadowShape], shape: ShadowShape) -> None:
        names = ', '.join(sorted(each.value for each in wired)) or 'no'
        super().__init__(f'{runner} runs the {names} shape(s) only (got {shape.value!r})')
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


def _log_exhaustion(
    cell_id: str, implementer: EvalConfig, refusal: ProviderRefusalRecord, result_path: Path,
) -> None:
    logger.warning(
        f'Shadow cell {cell_id}: {implementer.model} plan read as credits_exhausted '
        f'from its {refusal["role"]} refusal, HTTP {refusal["status"]}: {refusal["message"]} (result {result_path})'
    )


def _run_outcome(
    request: CellRequest,
    implementer: EvalConfig,
    result: EvalResult,
    metrics: EvalMetrics,
    results: ResultStore,
    *,
    served_model: str | None,
    cost_credits: float,
) -> CellRunOutcome:
    """The outcome of *implementer*'s run of the cell's plan."""
    end, exhausting = _run_end(result.outcome, metrics, implementer)
    result_path = results.path_for(result)
    if exhausting is not None:
        _log_exhaustion(request.cell.cell_id, implementer, exhausting, result_path)
    return CellRunOutcome(
        end=end,
        metrics=metrics,
        result_path=result_path,
        cost_usd=metrics.cost_usd,
        cost_credits=cost_credits,
        served_model=served_model,
    )


def _refuse_other_shapes(runner: object, wired: ShadowShape, request: CellRequest) -> None:
    if request.cell.shape is not wired:
        raise ShapeNotWired(type(runner).__name__, (wired,), request.cell.shape)


def _planned_fixture(
    request: CellRequest,
    plan: dict | None,
    base_config: OrchestratorConfig,
    verify_commands: Callable[[str], dict[str, str]],
) -> dict:
    """The cell's fixture, *plan* reopened and owned by the fixture id; a plan-requiring shape refuses None."""
    cell = request.cell
    fixture = build_live_fixture(
        request.task,
        base_sha=cell.base_sha,
        project_root=base_config.project_root,
        plan=plan,
        verify_commands=verify_commands(cell.project_id),
        shape=cell.shape,
        cell_id=cell.cell_id,
    )
    # The workflow re-plans live from an initial plan owned by another task id.
    return {**fixture, 'plan': {**fresh_plan(fixture['plan']), 'task_id': fixture['id']}}


async def _execute_plan(
    worktree: Path,
    implementer: EvalConfig,
    base_config: OrchestratorConfig,
    usage_gate: UsageGate | None,
    results: ResultStore,
) -> tuple[EvalResult, EvalMetrics]:
    """*implementer* executes the prepared cell's plan in its worktree."""
    result = await run_shadow_eval(
        cell_fixture_path(worktree),
        implementer,
        base_config,
        worktree_path=worktree,
        usage_gate=usage_gate,
        store=results,
        timeout_override=SHADOW_CELL_CEILING_MINUTES,
    )
    return result, EvalMetrics.from_dict(result.metrics)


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
        _refuse_other_shapes(self, ShadowShape.IMPLEMENTER, request)
        if request.plan is None:
            raise ProductionPlanMissing(request.cell.task_id)
        fixture = _planned_fixture(request, request.plan, self._base_config, self._verify_commands)
        return await open_cell_worktree(self._base_config.project_root, fixture, request.cell.base_sha)

    async def run(self, request: CellRequest, worktree: Path) -> CellRunOutcome:
        started_at = self._clock()
        result, metrics = await _execute_plan(
            worktree, request.candidate, self._base_config, self._usage_gate, self._results,
        )
        return _run_outcome(
            request, request.candidate, result, metrics, self._results,
            served_model=_served_model(metrics),
            cost_credits=charged_credits(request, _candidate_tokens(metrics), started_at, self._clock()),
        )

    async def release(self, request: CellRequest, worktree: Path) -> None:
        await release_cell(self._base_config.project_root, worktree)


class IncumbentImplementerUnresolved(ValueError):
    """``shadow_eval.consequence_implementer`` names no implementer-role ``EvalConfig``."""

    def __init__(self, name: str, found: EvalConfig | None) -> None:
        what = 'no EvalConfig' if found is None else f'a {found.role.value}-role EvalConfig'
        super().__init__(
            f'shadow_eval.consequence_implementer={name!r} names {what} '
            f'(evals/configs.py::get_config_by_name); consequence leg 2 needs an implementer-role incumbent'
        )
        self.name = name


def _incumbent_implementer(base_config: OrchestratorConfig) -> EvalConfig:
    name = base_config.shadow_eval.consequence_implementer
    found = get_config_by_name(name)
    if found is None or found.role is not RoleUnderTest.IMPLEMENTER:
        raise IncumbentImplementerUnresolved(name, found)
    return found


class ConsequenceShadowRunner:
    """Runs consequence leg 2: the incumbent implementer executes the candidate architect's plan.

    The candidate under test is the architect, which leg 2 never runs: the
    outcome stamps no served model of it and charges its plan no credits. The
    incumbent is resolved from config at each use, since ``shadow_eval`` is
    hot-reloadable.
    """

    def __init__(
        self,
        base_config: OrchestratorConfig,
        *,
        usage_gate: UsageGate | None,
        results: ResultStore,
        verify_commands: Callable[[str], dict[str, str]] = live_verify_commands,
    ) -> None:
        self._base_config = base_config
        self._usage_gate = usage_gate
        self._results = results
        self._verify_commands = verify_commands

    async def prepare(self, request: CellRequest) -> Path:
        _refuse_other_shapes(self, ShadowShape.ARCHITECT_CONSEQUENCE, request)
        _incumbent_implementer(self._base_config)
        fixture = _planned_fixture(request, request.plan, self._base_config, self._verify_commands)
        return await open_cell_worktree(self._base_config.project_root, fixture, request.cell.base_sha)

    async def run(self, request: CellRequest, worktree: Path) -> CellRunOutcome:
        implementer = _incumbent_implementer(self._base_config)
        result, metrics = await _execute_plan(
            worktree, implementer, self._base_config, self._usage_gate, self._results,
        )
        return _run_outcome(request, implementer, result, metrics, self._results, served_model=None, cost_credits=0.0)

    async def release(self, request: CellRequest, worktree: Path) -> None:
        await release_cell(self._base_config.project_root, worktree)
