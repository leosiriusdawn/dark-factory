"""Consequence leg 1: a live candidate architect, plan-only, at production's base and turn ceiling.

Implements ``shadow_run_contract.ShadowRunner`` for the architect shape
(``plans/live-shadow-eval-prd.md``, task 5390). The cell is prepared as the
implementer shape's is (``evals/shadow_cell.py::open_cell_worktree``), run
through ``run_shadow_architect_eval`` in that prepared worktree, and released
whole. The plan the candidate wrote is read before release and carried in the
outcome, so the coordinator can hand it to consequence leg 2.

A run whose architect was never asked is not a measurement of the candidate:
an exhausted pool ends the run on the usage cap, and any other never-asked
refusal raises ``ArchitectNotMeasured`` rather than being scored as a
plan-less candidate (INV-11). A codex architect that did not finish while
codex's ChatGPT login is absent ends ``chatgpt_login_absent``, as an
implementer cell does (``evals/shadow_chatgpt_login.py::ended_without_chatgpt_login``).

When consequence leg 2 is enabled, its incumbent implementer must resolve
before leg 1 spends anything, so a misnamed incumbent refuses the cell at
prepare rather than after the candidate architect has run.
"""

from __future__ import annotations

import math
from collections.abc import Callable
from datetime import datetime
from pathlib import Path
from typing import Any

from shared.cli_invoke import DEFAULT_CAP_WAIT_SANITY_SECS, AgentResult
from shared.usage_gate import UsageGate

from orchestrator.agents.invoke import invoke_agent
from orchestrator.agents.token_pricing import TokenUsage
from orchestrator.config import OrchestratorConfig
from orchestrator.evals.architect_eval import (
    ArchitectEvalDeps,
    InvokeAgent,
    JudgePlan,
    open_eval_artifacts,
)
from orchestrator.evals.configs import EvalConfig
from orchestrator.evals.judge import judge_plan_quality
from orchestrator.evals.live_fixture import build_live_fixture, live_verify_commands
from orchestrator.evals.measurement import MeasurementStage, UnmeasuredCause
from orchestrator.evals.metrics import EvalMetrics
from orchestrator.evals.results import EvalResult, ResultStore
from orchestrator.evals.shadow_cell import (
    cell_fixture_path,
    charged_credits,
    open_cell_worktree,
    refuse_other_shapes,
    release_cell,
)
from orchestrator.evals.shadow_chatgpt_login import (
    ended_without_chatgpt_login,
    log_chatgpt_login_absent,
    resolve_chatgpt_login,
)
from orchestrator.evals.shadow_invocation import run_shadow_architect_eval
from orchestrator.evals.shadow_runner import incumbent_implementer
from orchestrator.shadow_run_contract import CellRequest, CellRunOutcome, RunEnd
from orchestrator.shadow_types import ShadowShape
from orchestrator.time_sources import resolve_wall_time_source

__all__ = ['ArchitectNotMeasured', 'ArchitectShadowRunner']

_PLAN_ONLY_CELL_CEILING_MINUTES = math.ceil(DEFAULT_CAP_WAIT_SANITY_SECS / 60)
"""A plan-only architect cell's wall-clock ceiling, sized to sit out the longest cap wait.

Its one invocation runs under ``architect_eval.py::invoke_architect``'s own
progress-aware timeout, not a workflow cell's run limit, so it has no
active-time stuck-catcher until task 13613. A wall-clock-only backend gets this
ceiling as its watchdog (``architect_eval.py::architect_invocation``).
"""


class ArchitectNotMeasured(RuntimeError):
    """The candidate architect was never asked, so the cell measured nothing of it."""

    def __init__(self, cell_id: str, cause: UnmeasuredCause, reason: str, result_path: Path) -> None:
        super().__init__(
            f'Shadow cell {cell_id}: the candidate architect was never asked '
            f'({cause.value}: {reason}); not scored as a candidate outcome (result {result_path})'
        )
        self.cause = cause
        self.result_path = result_path


def _architect_refusals(metrics: EvalMetrics) -> list[tuple[UnmeasuredCause, str]]:
    return [
        (UnmeasuredCause(record['cause']), record['reason'])
        for record in metrics.invocation_errors or []
        if MeasurementStage(record['stage']) is MeasurementStage.ARCHITECT
    ]


def _run_end(
    cell_id: str, metrics: EvalMetrics, result_path: Path, *,
    outcome: str, candidate: EvalConfig, chatgpt_login: Callable[[], bool],
) -> RunEnd:
    """How the run ended; raises, naming the persisted result, when the architect was never asked but not for the cap or the login."""
    refusals = _architect_refusals(metrics)
    if any(cause is UnmeasuredCause.CAP_EXHAUSTED for cause, _reason in refusals):
        return RunEnd.USAGE_CAP
    if ended_without_chatgpt_login(outcome, candidate, chatgpt_login):
        log_chatgpt_login_absent(cell_id, candidate)
        return RunEnd.CHATGPT_LOGIN_ABSENT
    if metrics.cap_tainted:
        cause, reason = refusals[0] if refusals else (UnmeasuredCause.LEGACY_UNCLASSIFIED, 'no record')
        raise ArchitectNotMeasured(cell_id, cause, reason, result_path)
    return RunEnd.COMPLETED


def _architect_tokens(metrics: EvalMetrics) -> TokenUsage:
    return TokenUsage(
        input_tokens=metrics.input_tokens, output_tokens=metrics.output_tokens,
        cache_read_tokens=metrics.cache_read_tokens, cache_create_tokens=metrics.cache_create_tokens,
    )


async def _keep_worktree(_project_root: Path, _worktree: Path) -> None:
    """The cell's worktree outlives the eval call: release owns its removal, and the plan is read first."""


class ArchitectShadowRunner:
    """Runs an architect-shape cell: the candidate plans the task live, and nothing executes the plan."""

    def __init__(
        self,
        base_config: OrchestratorConfig,
        *,
        usage_gate: UsageGate | None,
        results: ResultStore,
        verify_commands: Callable[[str], dict[str, str]] = live_verify_commands,
        invoke: InvokeAgent = invoke_agent,
        judge: JudgePlan = judge_plan_quality,
        clock: Callable[[], datetime] | None = None,
        chatgpt_login: Callable[[], bool] | None = None,
    ) -> None:
        self._base_config = base_config
        self._usage_gate = usage_gate
        self._results = results
        self._verify_commands = verify_commands
        self._invoke = invoke
        self._judge = judge
        self._clock = resolve_wall_time_source(clock)
        self._chatgpt_login = resolve_chatgpt_login(chatgpt_login)

    async def prepare(self, request: CellRequest) -> Path:
        refuse_other_shapes(self, ShadowShape.ARCHITECT, request)
        if ShadowShape.ARCHITECT_CONSEQUENCE in self._base_config.shadow_eval.shapes:
            incumbent_implementer(self._base_config)
        cell = request.cell
        fixture = build_live_fixture(
            request.task,
            base_sha=cell.base_sha,
            project_root=self._base_config.project_root,
            plan=None,
            verify_commands=self._verify_commands(cell.project_id),
            shape=cell.shape,
            cell_id=cell.cell_id,
            max_architect_turns=self._base_config.max_turns.architect,
        )
        return await open_cell_worktree(self._base_config.project_root, fixture, cell.base_sha)

    async def run(self, request: CellRequest, worktree: Path) -> CellRunOutcome:
        served_models: list[str] = []

        async def invoke(**kwargs: Any) -> AgentResult:
            result = await self._invoke(**kwargs)
            if result.model_id:
                served_models.append(result.model_id)
            return result

        async def adopt_worktree(*_args: Any, **_kwargs: Any) -> tuple[Path, str]:
            return worktree, worktree.name

        started_at = self._clock()
        result = await run_shadow_architect_eval(
            cell_fixture_path(worktree),
            request.candidate,
            self._base_config,
            usage_gate=self._usage_gate,
            timeout_override=_PLAN_ONLY_CELL_CEILING_MINUTES,
            deps=ArchitectEvalDeps(
                store=self._results,
                create_worktree=adopt_worktree,
                cleanup_worktree=_keep_worktree,
                invoke=invoke,
                judge=self._judge,
            ),
        )
        plan = open_eval_artifacts(worktree).read_plan()
        return self._outcome(request, result, plan, served_models, started_at)

    def _outcome(
        self, request: CellRequest, result: EvalResult, plan: dict | None,
        served_models: list[str], started_at: datetime,
    ) -> CellRunOutcome:
        metrics = EvalMetrics.from_dict(result.metrics)
        result_path = self._results.path_for(result)
        return CellRunOutcome(
            end=_run_end(
                request.cell.cell_id, metrics, result_path,
                outcome=result.outcome, candidate=request.candidate, chatgpt_login=self._chatgpt_login,
            ),
            metrics=metrics,
            result_path=result_path,
            cost_usd=metrics.cost_usd,
            cost_credits=charged_credits(request, _architect_tokens(metrics), started_at, self._clock()),
            plan=plan or None,
            served_model=served_models[-1] if served_models else None,
        )

    async def release(self, request: CellRequest, worktree: Path) -> None:
        await release_cell(self._base_config.project_root, worktree)
