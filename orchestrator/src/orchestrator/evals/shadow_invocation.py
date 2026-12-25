"""The invocation profile a live shadow cell runs under, and the only entry points that run one.

The entry points are ``run_shadow_eval``, ``run_shadow_architect_eval`` and
``run_shadow_end_to_end``: each is its corpus runner under ``SHADOW_PROFILE``.

Leaf δ of ``plans/live-shadow-eval-prd.md`` (task 5386). The probe that refuses
a cell until this profile isolates is ``evals/shadow_isolation.py``. A shadow
cell runs under production's conditions (contracts C3 and C4, decision 5;
task 11768), so its comparison with the production arm measures the
candidate and not the harness.
"""

from __future__ import annotations

import asyncio
import logging
from dataclasses import dataclass
from pathlib import Path

from shared.eval_lane import SHADOW_FIXTURE_ID_RE
from shared.git_async import run_git
from shared.project_layout import verify_logs_dir

from orchestrator.config import (
    OrchestratorConfig,
    RoutingConfig,
    RoutingRule,
    resolve_module_configs,
)
from orchestrator.evals.architect_eval import ArchitectEvalDeps
from orchestrator.evals.cell_run_limit import ActiveTimeLimit
from orchestrator.evals.configs import EvalConfig
from orchestrator.evals.eval_gate import GATE_UNSET, InjectedGate
from orchestrator.evals.results import EvalResult, ResultStore
from orchestrator.evals.runner import (
    CellProfile,
    build_eval_orch_config,
    run_architect_eval,
    run_end_to_end,
    run_eval,
)
from orchestrator.task_verify_dispatch import TaskVerifyPort
from orchestrator.verify import VerifyInfraError, VerifyResult, run_scoped_verification
from orchestrator.verify_categories import INFRA_TRANSIENT_CATEGORIES

logger = logging.getLogger(__name__)

__all__ = [
    'SHADOW_PROFILE',
    'ScopedFinalGate',
    'build_shadow_orch_config',
    'run_shadow_architect_eval',
    'run_shadow_end_to_end',
    'run_shadow_eval',
]


def build_shadow_orch_config(
    config: EvalConfig,
    task: dict,
    base_config: OrchestratorConfig | None = None,
    memory_endpoint: str | None = None,
    architect_config: EvalConfig | None = None,
    judge_config: EvalConfig | None = None,
) -> OrchestratorConfig:
    """The corpus eval config for a shadow fixture, under production's conditions.

    It refuses a memory endpoint and a non-shadow fixture id. Strict MCP, the
    null memory sentinel and the base's sandbox are inherited through
    ``build_eval_orch_config``; ``_production_parity`` then puts back what the
    corpus profile pins and production resolves differently.
    """
    if base_config is None:
        raise ValueError(
            "build_shadow_orch_config requires an explicit base_config: production's "
            'conditions are read from it'
        )
    if memory_endpoint is not None:
        raise ValueError(
            f'build_shadow_orch_config: memory_endpoint={memory_endpoint!r} is refused; '
            f"a shadow cell's harness memory stays on the null sentinel"
        )
    task_id = str(task.get('id') or '')
    if not SHADOW_FIXTURE_ID_RE.fullmatch(task_id):
        raise ValueError(
            f'build_shadow_orch_config: fixture id {task_id!r} is not a shadow fixture id '
            f'(shared/src/shared/eval_lane.py::SHADOW_FIXTURE_ID_RE); only a fixture '
            f'minted by evals/live_fixture.py::build_live_fixture is contained by '
            f'escalation Gate 0'
        )
    corpus_config = build_eval_orch_config(
        config, task, base_config,
        architect_config=architect_config, judge_config=judge_config,
    )
    roles_under_test = ('implementer', 'architect') if architect_config else ('implementer',)
    parity = _production_parity(corpus_config, base_config)
    return parity.model_copy(update={
        'routing': _pin_roles_under_test(parity.routing, roles_under_test),
    })


def _production_parity(corpus_config: OrchestratorConfig, base: OrchestratorConfig) -> OrchestratorConfig:
    """*corpus_config* with production's reviewer seat, debugger budget and effort, and loop limits from *base*.

    The debugger keeps the candidate's model and backend. Turn caps,
    ``max_verify_attempts``, ``max_amendment_rounds`` and ``review.*`` are
    already the base's through ``build_eval_orch_config``.
    """
    return corpus_config.model_copy(update={
        'models': corpus_config.models.model_copy(update={'reviewer': base.models.reviewer}),
        'backends': corpus_config.backends.model_copy(update={'reviewer': base.backends.reviewer}),
        'effort': corpus_config.effort.model_copy(update={
            'reviewer': base.effort.reviewer, 'debugger': base.effort.debugger,
        }),
        'budgets': corpus_config.budgets.model_copy(update={
            'reviewer': base.budgets.reviewer, 'debugger': base.budgets.debugger,
        }),
        'max_review_cycles': base.max_review_cycles,
        'max_execute_iterations': base.max_execute_iterations,
    })


def _pin_roles_under_test(routing: RoutingConfig, roles: tuple[str, ...]) -> RoutingConfig:
    """*routing* with no policy rule setting a role under test's effort or model.

    Before each rule that could match a role in *roles* and sets an effort, a
    copy narrowed to that role, with its effort and model cleared, takes the
    first match. The role keeps the rule's id, budget and turn headroom and the
    candidate's effort; every other role still meets the original rule.
    """
    rules: list[RoutingRule] = []
    for rule in routing.rules:
        for role in roles:
            if rule.set.effort is None or (rule.match.role is not None and role not in rule.match.role):
                continue
            pinned = rule.model_copy(update={
                'match': rule.match.model_copy(update={'role': [role]}),
                'set': rule.set.model_copy(update={'effort': None, 'model': None}),
            })
            if pinned not in rules:
                rules.append(pinned)
        rules.append(rule)
    return routing.model_copy(update={'rules': rules})


@dataclass(frozen=True)
class ScopedFinalGate:
    """Production's scoped task verify over the modules a cell's diff touches, at its final tip.

    Each changed file resolves to its module as ``config.for_module`` resolves
    a module path; a diff no registered module covers verifies globally, as
    production does with no module configs. An infrastructure failure is
    retried within production's ``verify_infra_retry_*`` window, as the
    workflow's own verify is, so it is not read as the candidate's.
    """

    verify: TaskVerifyPort = run_scoped_verification

    async def __call__(
        self,
        worktree: Path,
        config: OrchestratorConfig,
        *,
        base_commit: str,
        task_id: str,
        attempt_id: int,
    ) -> VerifyResult:
        files = await _changed_files(worktree, base_commit)
        modules = resolve_module_configs(config, files).configs

        async def verify_once() -> VerifyResult:
            return await self.verify(
                worktree, config, modules,
                task_files=files, attempt_id=attempt_id, task_id=task_id,
                archive_root=verify_logs_dir(config.project_root), role='task',
            )

        for attempt in range(1, config.verify_infra_retry_max_attempts):
            try:
                result = await verify_once()
            except VerifyInfraError as e:
                logger.warning(f'Final gate of {task_id}: infra failure on attempt {attempt}, retrying: {e}')
            else:
                if not _infra_transient(result):
                    return result
                logger.warning(f'Final gate of {task_id}: infra-transient {result.category} on attempt {attempt}, retrying')
            await asyncio.sleep(_infra_backoff_secs(config, attempt))
        return await verify_once()


def _infra_transient(result: VerifyResult) -> bool:
    return not result.passed and (result.category or '') in INFRA_TRANSIENT_CATEGORIES


def _infra_backoff_secs(config: OrchestratorConfig, attempt: int) -> float:
    return min(
        config.verify_infra_retry_backoff_secs * 2 ** (attempt - 1),
        config.verify_infra_retry_max_backoff_secs,
    )


async def _changed_files(worktree: Path, base_commit: str) -> list[str]:
    diff = await run_git(['git', 'diff', '--name-only', '-z', f'{base_commit}..HEAD'], cwd=worktree)
    if not diff.ok:
        raise RuntimeError(
            f'git diff --name-only {base_commit}..HEAD failed in {worktree} '
            f'(rc={diff.returncode}): {diff.stderr[:200]}'
        )
    return [name for name in diff.stdout.split('\0') if name]


SHADOW_PROFILE = CellProfile(
    build_shadow_orch_config, run_scoped_verification, ScopedFinalGate(), ActiveTimeLimit(),
)
"""Shadow cells replay live tasks cut from recent main, so production's scoped gates fit, in the workflow and at the end.

They wait on production's verify slots and account limits, so only active time ends one.
"""


async def run_shadow_eval(
    task_path: Path,
    config: EvalConfig,
    base_config: OrchestratorConfig,
    *,
    trial: int = 1,
    timeout_override: int | None = None,
    worktree_path: Path | None = None,
    judge_config: EvalConfig | None = None,
    usage_gate: InjectedGate = GATE_UNSET,
    store: ResultStore | None = None,
) -> EvalResult:
    """``run_eval`` under ``SHADOW_PROFILE``."""
    return await run_eval(
        task_path, config, base_config, trial, timeout_override, worktree_path,
        judge_config=judge_config, usage_gate=usage_gate, store=store,
        profile=SHADOW_PROFILE,
    )


async def run_shadow_end_to_end(
    task_path: Path,
    arch_config: EvalConfig,
    impl_config: EvalConfig,
    base_config: OrchestratorConfig,
    *,
    trial: int = 1,
    timeout_override: int | None = None,
    usage_gate: InjectedGate = GATE_UNSET,
    store: ResultStore | None = None,
    worktree_path: Path | None = None,
) -> EvalResult:
    """``run_end_to_end`` under ``SHADOW_PROFILE``."""
    return await run_end_to_end(
        task_path, arch_config, impl_config, base_config, trial, timeout_override,
        usage_gate=usage_gate, store=store, profile=SHADOW_PROFILE,
        worktree_path=worktree_path,
    )


async def run_shadow_architect_eval(
    task_path: Path,
    config: EvalConfig,
    base_config: OrchestratorConfig,
    *,
    trial: int = 1,
    timeout_override: int | None = None,
    usage_gate: InjectedGate = GATE_UNSET,
    deps: ArchitectEvalDeps | None = None,
) -> EvalResult:
    """``run_architect_eval`` under ``SHADOW_PROFILE``."""
    return await run_architect_eval(
        task_path, config, base_config, trial, timeout_override,
        usage_gate=usage_gate, deps=deps, profile=SHADOW_PROFILE,
    )
