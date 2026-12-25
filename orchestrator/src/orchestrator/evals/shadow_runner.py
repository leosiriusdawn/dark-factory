"""The workflow-cell shadow runners: the implementer shape, consequence leg 2 and the end-to-end shape.

The implementer shape re-runs production's accepted plan with the candidate
implementer; consequence leg 2 runs the candidate architect's plan with the
incumbent implementer; the end-to-end shape has the candidate plan live and
execute its own plan. Each runs in its own worktree.

All three implement ``shadow_run_contract.ShadowRunner`` (``plans/live-shadow-eval-prd.md``,
tasks 5388, 5390 and 5391). A cell is prepared and released through
``evals/shadow_cell.py`` and run through ``run_shadow_eval``, or
``run_shadow_end_to_end`` for the end-to-end shape. No runner holds state
between calls or shares any across cells, so any number of cells run at once.

Waiting on a usage cap belongs to the borrowed gate and
``invoke_with_cap_retry``. A runner only reports how the run ended: a cell
that spent the cap-wait sanity bound, or that its provider refused on a limit,
is excluded rather than scored. A subscription cell is charged the credits of
its candidate's own tokens, and ends ``credits_exhausted`` when its plan's
classifier reads the refusal of its last candidate invocation as exhaustion (``evals/credit_exhaustion.py``).
A codex cell that did not reach done while codex's ChatGPT login is absent
ends ``chatgpt_login_absent``: the eval profile lets a codex child run on no
other credential, so the run says nothing of the candidate
(``evals/shadow_chatgpt_login.py``). The login is read only on that path.
However a run ends, its final tip is kept before the worktree is released
(``shadow_cell.py::keep_cell_tip``); a tip that cannot be kept never fails the cell.
"""

from __future__ import annotations

import copy
import logging
from collections.abc import Callable, Mapping
from dataclasses import replace
from datetime import datetime
from pathlib import Path
from types import MappingProxyType
from typing import Any

from shared.usage_gate import UsageGate

from orchestrator.agents.roles import IMPLEMENTER
from orchestrator.agents.token_pricing import TokenUsage
from orchestrator.config import OrchestratorConfig
from orchestrator.evals.configs import EvalConfig, resolve_incumbent_implementer
from orchestrator.evals.credit_exhaustion import exhausting_refusal
from orchestrator.evals.live_fixture import build_live_fixture, live_verify_commands
from orchestrator.evals.metrics import (
    EvalMetrics,
    ProviderRefusalRecord,
    reached_done,
)
from orchestrator.evals.outcome import EvalOutcome
from orchestrator.evals.results import EvalResult, ResultStore
from orchestrator.evals.shadow_cell import (
    cell_fixture_path,
    charged_credits,
    keep_cell_tip,
    open_cell_worktree,
    refuse_other_shapes,
    release_cell,
)
from orchestrator.evals.shadow_chatgpt_login import (
    ended_without_chatgpt_login,
    log_chatgpt_login_absent,
    resolve_chatgpt_login,
)
from orchestrator.evals.shadow_invocation import run_shadow_end_to_end, run_shadow_eval
from orchestrator.shadow_run_contract import CellRequest, CellRunOutcome, RunEnd
from orchestrator.shadow_types import ShadowShape
from orchestrator.time_sources import resolve_wall_time_source

__all__ = [
    'ConsequenceShadowRunner',
    'EndToEndShadowRunner',
    'ImplementerShadowRunner',
    'ProductionPlanMissing',
    'fresh_plan',
    'incumbent_implementer',
]

logger = logging.getLogger(__name__)

_PLAN_ITEM_KINDS = ('prerequisites', 'steps')
_EXECUTION_RECORDS = ('deviations',)
"""Per-item records production appends while executing (``artifacts.py::TaskArtifacts.append_step_deviation``)."""

_RUN_ENDS: Mapping[str, RunEnd] = MappingProxyType({
    EvalOutcome.CAP_PATIENCE_SPENT: RunEnd.USAGE_CAP,
    EvalOutcome.PROVIDER_LIMIT: RunEnd.PROVIDER_LIMIT,
    EvalOutcome.STUCK: RunEnd.STUCK,
})
"""The eval outcomes that say nothing of the candidate; every other outcome is a completed run."""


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


def _served_model(metrics: EvalMetrics) -> str | None:
    """The model the provider reported serving the implementer, None when no dispatch observed one."""
    records = (metrics.dispatched_models or {}).get(IMPLEMENTER.name, [])
    return next((record['served_model_id'] for record in records if record['served_model_id']), None)


def _run_end(
    outcome: str, metrics: EvalMetrics, executor: EvalConfig, chatgpt_login: Callable[[], bool],
) -> tuple[RunEnd, ProviderRefusalRecord | None]:
    """How the run ended, with the refusal that ended it CREDITS_EXHAUSTED (None for any other end)."""
    if outcome == EvalOutcome.CAP_PATIENCE_SPENT:
        return RunEnd.USAGE_CAP, None
    if ended_without_chatgpt_login(outcome, executor, chatgpt_login):
        return RunEnd.CHATGPT_LOGIN_ABSENT, None
    if not reached_done(outcome):
        refusal = exhausting_refusal(executor.model, metrics.candidate_refusals or ())
        if refusal is not None:
            return RunEnd.CREDITS_EXHAUSTED, refusal
    return _RUN_ENDS.get(outcome, RunEnd.COMPLETED), None


def _candidate_tokens(metrics: EvalMetrics) -> TokenUsage | None:
    """The candidate's own tokens (its ``metrics.py::CANDIDATE_WORKFLOW_ROLES``), None when the run recorded none."""
    usage = metrics.candidate_usage
    if usage is None:
        return None
    return TokenUsage(
        input_tokens=usage['input_tokens'], output_tokens=usage['output_tokens'],
        cache_read_tokens=usage['cache_read_tokens'], cache_create_tokens=usage['cache_create_tokens'],
    )


def _log_exhaustion(
    cell_id: str, executor: EvalConfig, refusal: ProviderRefusalRecord, result_path: Path,
) -> None:
    logger.warning(
        f'Shadow cell {cell_id}: {executor.model} plan read as credits_exhausted '
        f'from its {refusal["role"]} refusal, HTTP {refusal["status"]}: {refusal["message"]} (result {result_path})'
    )


def _run_outcome(
    request: CellRequest,
    executor: EvalConfig,
    result: EvalResult,
    metrics: EvalMetrics,
    results: ResultStore,
    *,
    served_model: str | None,
    cost_credits: float,
    chatgpt_login: Callable[[], bool],
) -> CellRunOutcome:
    """The outcome of *executor*'s run of the cell: the candidate, or consequence leg 2's incumbent implementer."""
    end, exhausting = _run_end(result.outcome, metrics, executor, chatgpt_login)
    result_path = results.path_for(result)
    if exhausting is not None:
        _log_exhaustion(request.cell.cell_id, executor, exhausting, result_path)
    if end is RunEnd.CHATGPT_LOGIN_ABSENT:
        log_chatgpt_login_absent(request.cell.cell_id, executor)
    return CellRunOutcome(
        end=end,
        metrics=metrics,
        result_path=result_path,
        cost_usd=metrics.cost_usd,
        cost_credits=cost_credits,
        served_model=served_model,
    )


def _candidate_outcome(
    request: CellRequest,
    result: EvalResult,
    results: ResultStore,
    started_at: datetime,
    finished_at: datetime,
    chatgpt_login: Callable[[], bool],
) -> CellRunOutcome:
    """The outcome of the candidate's own run of the cell, charged for its tokens over the run."""
    metrics = EvalMetrics.from_dict(result.metrics)
    return _run_outcome(
        request, request.candidate, result, metrics, results,
        served_model=_served_model(metrics),
        cost_credits=charged_credits(request, _candidate_tokens(metrics), started_at, finished_at),
        chatgpt_login=chatgpt_login,
    )


async def _keeping_tip(
    outcome: CellRunOutcome, request: CellRequest, worktree: Path, project_root: Path, result_path: Path,
) -> CellRunOutcome:
    """*outcome* carrying the cell's kept final tip; without one, logged at ERROR, when it could not be kept."""
    cell = request.cell
    try:
        tip_sha = await keep_cell_tip(project_root, worktree, cell.cell_id, cell.base_sha, result_path)
    except (OSError, RuntimeError) as e:
        logger.error(f'Shadow cell {cell.cell_id}: its final tip was not kept: {type(e).__name__}: {e}')
        return outcome
    return replace(outcome, tip_sha=tip_sha)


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
) -> EvalResult:
    """*implementer* executes the prepared cell's plan in its worktree."""
    return await run_shadow_eval(
        cell_fixture_path(worktree),
        implementer,
        base_config,
        worktree_path=worktree,
        usage_gate=usage_gate,
        store=results,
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
        chatgpt_login: Callable[[], bool] | None = None,
    ) -> None:
        self._clock = resolve_wall_time_source(clock)
        self._chatgpt_login = resolve_chatgpt_login(chatgpt_login)
        self._base_config = base_config
        self._usage_gate = usage_gate
        self._results = results
        self._verify_commands = verify_commands

    async def prepare(self, request: CellRequest) -> Path:
        refuse_other_shapes(self, ShadowShape.IMPLEMENTER, request)
        if request.plan is None:
            raise ProductionPlanMissing(request.cell.task_id)
        fixture = _planned_fixture(request, request.plan, self._base_config, self._verify_commands)
        return await open_cell_worktree(self._base_config.project_root, fixture, request.cell.base_sha)

    async def run(self, request: CellRequest, worktree: Path) -> CellRunOutcome:
        started_at = self._clock()
        result = await _execute_plan(
            worktree, request.candidate, self._base_config, self._usage_gate, self._results,
        )
        outcome = _candidate_outcome(
            request, result, self._results, started_at, self._clock(), self._chatgpt_login,
        )
        return await _keeping_tip(
            outcome, request, worktree, self._base_config.project_root, self._results.path_for(result),
        )

    async def release(self, request: CellRequest, worktree: Path) -> None:
        await release_cell(self._base_config.project_root, worktree)


def incumbent_implementer(base_config: OrchestratorConfig) -> EvalConfig:
    """The implementer-role ``EvalConfig`` that ``shadow_eval.consequence_implementer`` names; raises otherwise."""
    return resolve_incumbent_implementer(base_config.shadow_eval.consequence_implementer)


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
        chatgpt_login: Callable[[], bool] | None = None,
    ) -> None:
        self._chatgpt_login = resolve_chatgpt_login(chatgpt_login)
        self._base_config = base_config
        self._usage_gate = usage_gate
        self._results = results
        self._verify_commands = verify_commands

    async def prepare(self, request: CellRequest) -> Path:
        refuse_other_shapes(self, ShadowShape.ARCHITECT_CONSEQUENCE, request)
        incumbent_implementer(self._base_config)
        fixture = _planned_fixture(request, request.plan, self._base_config, self._verify_commands)
        return await open_cell_worktree(self._base_config.project_root, fixture, request.cell.base_sha)

    async def run(self, request: CellRequest, worktree: Path) -> CellRunOutcome:
        implementer = incumbent_implementer(self._base_config)
        result = await _execute_plan(
            worktree, implementer, self._base_config, self._usage_gate, self._results,
        )
        metrics = EvalMetrics.from_dict(result.metrics)
        outcome = _run_outcome(
            request, implementer, result, metrics, self._results, served_model=None, cost_credits=0.0,
            chatgpt_login=self._chatgpt_login,
        )
        return await _keeping_tip(
            outcome, request, worktree, self._base_config.project_root, self._results.path_for(result),
        )

    async def release(self, request: CellRequest, worktree: Path) -> None:
        await release_cell(self._base_config.project_root, worktree)


class EndToEndShadowRunner:
    """Runs an end-to-end cell: the candidate plans live as architect and executes its plan as implementer."""

    def __init__(
        self,
        base_config: OrchestratorConfig,
        *,
        usage_gate: UsageGate | None,
        results: ResultStore,
        verify_commands: Callable[[str], dict[str, str]] = live_verify_commands,
        clock: Callable[[], datetime] | None = None,
        chatgpt_login: Callable[[], bool] | None = None,
    ) -> None:
        self._clock = resolve_wall_time_source(clock)
        self._chatgpt_login = resolve_chatgpt_login(chatgpt_login)
        self._base_config = base_config
        self._usage_gate = usage_gate
        self._results = results
        self._verify_commands = verify_commands

    async def prepare(self, request: CellRequest) -> Path:
        refuse_other_shapes(self, ShadowShape.END_TO_END, request)
        cell = request.cell
        fixture = build_live_fixture(
            request.task,
            base_sha=cell.base_sha,
            project_root=self._base_config.project_root,
            plan=None,
            verify_commands=self._verify_commands(cell.project_id),
            shape=cell.shape,
            cell_id=cell.cell_id,
        )
        return await open_cell_worktree(self._base_config.project_root, fixture, cell.base_sha)

    async def run(self, request: CellRequest, worktree: Path) -> CellRunOutcome:
        started_at = self._clock()
        result = await run_shadow_end_to_end(
            cell_fixture_path(worktree),
            request.candidate,
            request.candidate,
            self._base_config,
            worktree_path=worktree,
            usage_gate=self._usage_gate,
            store=self._results,
        )
        outcome = _candidate_outcome(
            request, result, self._results, started_at, self._clock(), self._chatgpt_login,
        )
        return await _keeping_tip(
            outcome, request, worktree, self._base_config.project_root, self._results.path_for(result),
        )

    async def release(self, request: CellRequest, worktree: Path) -> None:
        await release_cell(self._base_config.project_root, worktree)
