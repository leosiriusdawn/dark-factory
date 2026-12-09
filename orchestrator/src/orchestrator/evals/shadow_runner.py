"""The implementer shape's shadow runner: production's accepted plan, re-run by a candidate in its own worktree.

Implements ``shadow_eval.ShadowRunner`` (``plans/live-shadow-eval-prd.md``,
task 5388). A cell is prepared as a detached eval worktree at the cell's base
with its fixture beside it in a directory of the cell's own, run through
``run_shadow_eval``, and released by removing that whole directory. The runner holds no state between calls and none shared across
cells, so any number of cells run at once.

Waiting on a usage cap belongs to the borrowed gate and
``invoke_with_cap_retry``. The runner only reports how the run ended: a cell
that spent the cap-wait sanity bound, or that its provider refused on a limit,
is excluded rather than scored.
"""

from __future__ import annotations

import copy
import json
import math
from collections.abc import Callable, Mapping
from pathlib import Path
from types import MappingProxyType
from typing import Any

from shared.cli_invoke import DEFAULT_CAP_WAIT_SANITY_SECS
from shared.usage_gate import UsageGate

from orchestrator.agents.roles import IMPLEMENTER
from orchestrator.config import OrchestratorConfig
from orchestrator.evals.live_fixture import build_live_fixture, live_verify_commands
from orchestrator.evals.metrics import EvalMetrics
from orchestrator.evals.results import EvalResult, ResultStore
from orchestrator.evals.runner import CAP_PATIENCE_SPENT_OUTCOME, PROVIDER_LIMIT_OUTCOME
from orchestrator.evals.shadow_invocation import run_shadow_eval
from orchestrator.evals.snapshots import (
    cleanup_eval_worktree,
    create_eval_worktree,
    eval_worktree_root,
)
from orchestrator.shadow_eval import CellRequest, CellRunOutcome, RunEnd
from orchestrator.shadow_types import ShadowShape
from orchestrator.tree_removal import remove_tree

__all__ = [
    'SHADOW_CELL_CEILING_MINUTES',
    'ImplementerShadowRunner',
    'ProductionPlanMissing',
    'ShapeNotWired',
    'fresh_plan',
]

SHADOW_CELL_CEILING_MINUTES = math.ceil(DEFAULT_CAP_WAIT_SANITY_SECS / 60)
"""A cell's wall-clock ceiling: never shorter than a cap wait the gate may legitimately sit out (task 11768 replaces it)."""

_FIXTURE_NAME = 'fixture.json'
_WORKTREE_GLOB = 'run-*'
_PLAN_ITEM_KINDS = ('prerequisites', 'steps')
_EXECUTION_RECORDS = ('deviations',)
"""Per-item records production appends while executing (``artifacts.py::TaskArtifacts.append_step_deviation``)."""

_RUN_ENDS: Mapping[str, RunEnd] = MappingProxyType({
    CAP_PATIENCE_SPENT_OUTCOME: RunEnd.USAGE_CAP,
    PROVIDER_LIMIT_OUTCOME: RunEnd.PROVIDER_LIMIT,
})
"""The eval outcomes that say nothing of the candidate; every other outcome is a completed run."""


class ShapeNotWired(ValueError):
    """The cell's shape has no runner here."""

    def __init__(self, shape: ShadowShape) -> None:
        super().__init__(f'ImplementerShadowRunner runs the implementer shape only (got {shape.value!r})')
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


def _fixture_path(worktree: Path) -> Path:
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


def _served_model(metrics: EvalMetrics) -> str | None:
    """The model the provider reported serving the implementer, None when no dispatch observed one."""
    records = (metrics.dispatched_models or {}).get(IMPLEMENTER.name, [])
    return next((record['served_model_id'] for record in records if record['served_model_id']), None)


def _run_outcome(result: EvalResult, results: ResultStore) -> CellRunOutcome:
    metrics = EvalMetrics.from_dict(result.metrics)
    return CellRunOutcome(
        end=_RUN_ENDS.get(result.outcome, RunEnd.COMPLETED),
        metrics=metrics,
        result_path=results.path_for(result),
        cost_usd=metrics.cost_usd,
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
    ) -> None:
        self._base_config = base_config
        self._usage_gate = usage_gate
        self._results = results
        self._verify_commands = verify_commands

    async def prepare(self, request: CellRequest) -> Path:
        fixture = self._fixture(request)
        project_root = self._base_config.project_root
        try:
            worktree, _run_id = await create_eval_worktree(project_root, fixture['id'], request.cell.base_sha)
            _fixture_path(worktree).write_text(json.dumps(fixture, indent=2))
        except Exception:
            await _remove_cell(project_root, eval_worktree_root(project_root) / fixture['id'])
            raise
        return worktree

    def _fixture(self, request: CellRequest) -> dict:
        """The cell's fixture, its plan the one the request carries, reopened and owned by the fixture id."""
        cell = request.cell
        if cell.shape is not ShadowShape.IMPLEMENTER:
            raise ShapeNotWired(cell.shape)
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
        result = await run_shadow_eval(
            _fixture_path(worktree),
            request.candidate,
            self._base_config,
            worktree_path=worktree,
            usage_gate=self._usage_gate,
            store=self._results,
            timeout_override=SHADOW_CELL_CEILING_MINUTES,
        )
        return _run_outcome(result, self._results)

    async def release(self, request: CellRequest, worktree: Path) -> None:
        await _remove_cell(self._base_config.project_root, worktree.parent)
