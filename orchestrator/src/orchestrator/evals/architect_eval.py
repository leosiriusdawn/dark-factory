"""One architect eval cell as steps: invoke the architect, classify the attempt, assemble the cell.

Rationale: docs/plan-scoring-and-judge.md, "The architect cell: invoke,
classify, assemble (task 6737)".
"""

from __future__ import annotations

import asyncio
import dataclasses
import logging
from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass
from enum import StrEnum
from pathlib import Path
from typing import TYPE_CHECKING, Any, NamedTuple, Protocol

from shared.account_reserve import WorkClass, WorkKind
from shared.backends import Backend, parse_backend
from shared.cli_invoke import AgentResult, AllAccountsCappedException, invoke_with_cap_retry

from orchestrator.agents.invocation_scope import invocation_scope
from orchestrator.agents.invoke import (
    WALL_CLOCK_ONLY_BACKENDS,
    WALL_CLOCK_WIND_DOWN_SECS,
    invoke_agent,
)
from orchestrator.agents.roles import ARCHITECT
from orchestrator.agents.sandbox_dispatch import SandboxUnavailable
from orchestrator.agents.token_pricing import TokenUsage
from orchestrator.agents.write_set import (
    WriteSet,
    compute_write_set,
    ensure_sandbox_dirs,
    sandbox_tool_env,
)
from orchestrator.artifacts import TaskArtifacts, meta_root_for_worktree
from orchestrator.config import OrchestratorConfig
from orchestrator.mcp.plan_tools import deliver_markup_outbox
from orchestrator.mcp_lifecycle import _inject_plan_tools_mcp

from .cell_sandbox import CellSandbox, bind_cell_sandbox_backend
from .configs import EvalConfig
from .eval_gate import GateFactory, build_eval_usage_gate
from .judge import PlanQualityVerdict, judge_plan_quality, score_plan_structure
from .measurement import (
    MeasurementStage,
    Scored,
    Unmeasured,
    UnmeasuredCause,
    UnmeasuredRecord,
    classify_unmeasured,
    clip_reason,
    coerce_cost_usd,
    exception_reason,
)
from .metrics import (
    EndpointKind,
    EvalMetrics,
    RoleUnderTest,
    compose_cost_source,
    is_proxied_endpoint,
    read_decline_artifacts,
    resolve_cost_usd,
    resolve_terminal_kind,
)
from .outcome import EvalOutcome
from .plan_predicates import is_scorable_plan
from .replay_frame import REPLAY_FRAME_ID, ReplayFramedBriefingAssembler
from .results import CellName, ResultStore
from .snapshots import (
    cleanup_eval_worktree,
    create_eval_worktree,
    get_diff_between_commits,
)

if TYPE_CHECKING:
    from shared.usage_gate import UsageGate

logger = logging.getLogger(__name__)

_RESERVE_CLASS = WorkClass(kind=WorkKind.BACKGROUND, role='architect_eval')

CreateWorktree = Callable[..., Awaitable[tuple[Path, str]]]
CleanupWorktree = Callable[[Path, Path], Awaitable[None]]
OpenArtifacts = Callable[[Path], TaskArtifacts]
BuildPrompt = Callable[[OrchestratorConfig, dict, Path, str], Awaitable[str]]
InvokeAgent = Callable[..., Awaitable[AgentResult]]
CapRetry = Callable[..., Awaitable[AgentResult]]
ReadDiff = Callable[[Path, str, str], Awaitable[str]]


class JudgePlan(Protocol):
    """The plan judge: scores a plan against the landed diff, riding the cell's gate."""

    def __call__(
        self, plan: dict, reference_diff: str, task: dict, /, *, usage_gate: UsageGate | None,
    ) -> Awaitable[Scored[PlanQualityVerdict] | Unmeasured]: ...


CANDIDATE_ATTRIBUTABLE_CAUSES = frozenset({UnmeasuredCause.TIMEOUT})
"""Architect causes that still asked the candidate, so they never taint a cell."""


def architect_eval_mcp_scope(worktree: Path, *, markup_outbox: bool = False) -> dict[str, Any]:
    """The ONLY MCP an eval architect may reach: plan-tools, strictly scoped.

    The PAIR is the invariant (task 4757). A plan-tools config without the
    strict flag still ambient-merges the worktree's tracked ``.mcp.json``, i.e.
    the live escalation (:8102) and fused-memory (:8002) servers.

    The meta root is also the task root, matching ``open_eval_artifacts``:
    parallel trials of one task id must not share ``.task-meta/task-<id>``.

    *markup_outbox* launches plan-tools with its outbox, which a sandboxed
    architect needs (task 7927).
    """
    meta_root = meta_root_for_worktree(worktree)
    return {
        'mcp_config': _inject_plan_tools_mcp(
            None, worktree, ARCHITECT, task_root=meta_root, markup_outbox=markup_outbox,
        ),
        'strict_mcp_config': True,
    }


def architect_eval_isolation(orch_config: OrchestratorConfig, worktree: Path) -> dict[str, Any]:
    """The isolation-bearing kwargs of the eval architect's dispatch: the cell's sandbox gate and MCP scope.

    ``architect_invocation`` spreads them unchanged and
    ``shadow_isolation.py::architect_eval_leg`` probes them, so the probe a
    shadow cell is gated on reads what the cell dispatches. Derives no write
    set, so it needs no real worktree.
    """
    scope = invocation_scope(orch_config, ARCHITECT)
    return {
        'sandbox_modules': scope.sandbox_modules,
        'codex_auth': scope.codex_auth,
        **architect_eval_mcp_scope(worktree, markup_outbox=scope.sandboxed),
    }


def open_eval_artifacts(worktree: Path) -> TaskArtifacts:
    """The artifacts at the relocated meta root the plan-tools server writes to."""
    return TaskArtifacts(worktree, meta_root=meta_root_for_worktree(worktree))


async def build_eval_architect_prompt(
    orch_config: OrchestratorConfig, task_def: dict, worktree: Path, base_commit: str,
) -> str:
    """The production architect briefing for *task_def*, ending in the replay frame."""
    briefing = ReplayFramedBriefingAssembler(orch_config, base_commit=base_commit)
    return await briefing.build_architect_prompt(task_def, worktree=worktree)


def cell_label(task: dict, config: EvalConfig) -> str:
    return f"{task['id']} × {config.name}"


@dataclass(frozen=True)
class ArchitectEvalDeps:
    """Every effect boundary of one architect cell; the defaults are production."""

    store: ResultStore
    create_worktree: CreateWorktree = create_eval_worktree
    cleanup_worktree: CleanupWorktree = cleanup_eval_worktree
    open_artifacts: OpenArtifacts = open_eval_artifacts
    build_prompt: BuildPrompt = build_eval_architect_prompt
    invoke: InvokeAgent = invoke_agent
    judge: JudgePlan = judge_plan_quality
    read_reference_diff: ReadDiff = get_diff_between_commits
    gate_factory: GateFactory = build_eval_usage_gate
    cap_retry: CapRetry = invoke_with_cap_retry


@dataclass(frozen=True)
class ArchitectUsage:
    """The architect's usage: tokens and turns of its last attempt, winning duration."""

    input_tokens: int = 0
    output_tokens: int = 0
    cache_read_tokens: int = 0
    cache_create_tokens: int = 0
    turns: int = 0
    duration_ms: int = 0

    @property
    def tokens(self) -> TokenUsage:
        """The four token counts, as the pricing formula takes them."""
        return TokenUsage(
            input_tokens=self.input_tokens,
            output_tokens=self.output_tokens,
            cache_read_tokens=self.cache_read_tokens,
            cache_create_tokens=self.cache_create_tokens,
        )

    @classmethod
    def of(cls, result: AgentResult) -> ArchitectUsage:
        """The last attempt's usage; a provider that did not report one counts 0."""
        return cls(
            input_tokens=result.input_tokens or 0,
            output_tokens=result.output_tokens or 0,
            cache_read_tokens=result.cache_read_tokens or 0,
            cache_create_tokens=result.cache_create_tokens or 0,
            turns=result.turns or 0,
            duration_ms=result.duration_ms,
        )


@dataclass(frozen=True)
class ArchitectAttempt:
    """What invoking the architect left behind, before any scoring."""

    address: CellName
    worktree: Path
    outcome: EvalOutcome
    plan: dict
    declines: Mapping[str, dict | None]
    endpoint_kind: EndpointKind
    usage: ArchitectUsage = dataclasses.field(default_factory=ArchitectUsage)
    cost_usd: float = 0.0
    cost_source: str = 'cli'
    cli_cost_untrusted: bool = False
    unmeasured: Unmeasured | None = None
    sandbox_backend: CellSandbox | None = None


@dataclass
class _Progress:
    """How far one architect call has got, filled in as each of its effects lands."""

    artifacts: TaskArtifacts | None = None
    prices: dict[str, Any] | None = None
    spent_usd: float = 0.0
    sandbox_backend: CellSandbox | None = None


@dataclass(frozen=True)
class _Exit:
    """How the architect call ended, and what it had reached by then."""

    outcome: EvalOutcome
    plan: dict
    usage: ArchitectUsage = dataclasses.field(default_factory=ArchitectUsage)
    unmeasured: Unmeasured | None = None
    artifacts: TaskArtifacts | None = None
    prices: dict[str, Any] | None = None
    spent_usd: float = 0.0
    sandbox_backend: CellSandbox | None = None


async def invoke_architect(
    task: dict,
    config: EvalConfig,
    deps: ArchitectEvalDeps,
    *,
    build_orch_config: Callable[[], OrchestratorConfig],
    usage_gate: UsageGate | None,
    timeout_minutes: float,
) -> ArchitectAttempt:
    """Invoke the architect once in a fresh worktree and record what it left behind.

    *usage_gate* is borrowed: its owner, ``runner.py::run_architect_eval``,
    tears it down.
    """
    project_root = Path(task['project_root'])
    worktree, run_id = await deps.create_worktree(
        project_root, task['id'], task['pre_task_commit'],
        setup_commands=task.get('setup_commands'),
    )
    address = CellName(task['id'], config.name, run_id)
    call = _ArchitectCall(
        task, config, deps, worktree, build_orch_config, usage_gate, timeout_minutes,
    )
    try:
        ended = await call.run()
        declines = _read_declines(ended.artifacts, call.label)
    finally:
        await deps.cleanup_worktree(project_root, worktree)
    cli_cost_untrusted = is_proxied_endpoint(config.env_overrides)
    cost_usd, cost_source = _architect_cost(
        ended.usage, model=config.model, prices=ended.prices,
        spent_usd=ended.spent_usd, cli_cost_untrusted=cli_cost_untrusted,
    )
    return ArchitectAttempt(
        address=address,
        worktree=worktree,
        outcome=ended.outcome,
        plan=ended.plan,
        declines=declines,
        usage=ended.usage,
        cost_usd=cost_usd,
        cost_source=cost_source,
        cli_cost_untrusted=cli_cost_untrusted,
        endpoint_kind=config.endpoint_kind,
        unmeasured=ended.unmeasured,
        sandbox_backend=ended.sandbox_backend,
    )


@dataclass(frozen=True)
class _ArchitectCall:
    """One architect invocation in an existing worktree."""

    task: dict
    config: EvalConfig
    deps: ArchitectEvalDeps
    worktree: Path
    build_orch_config: Callable[[], OrchestratorConfig]
    usage_gate: UsageGate | None
    timeout_minutes: float

    @property
    def label(self) -> str:
        return cell_label(self.task, self.config)

    async def run(self) -> _Exit:
        """Every way the call can end, as an ``_Exit`` carrying how far it got."""
        progress = _Progress()
        try:
            result, artifacts = await self._ask(progress)
        except TimeoutError:
            ended = _timed_out(self.label, self.timeout_minutes, progress.spent_usd)
        except AllAccountsCappedException as e:
            ended = _cap_exhausted(self.label, e, progress.artifacts, progress.spent_usd)
        except Exception as e:
            ended = _harness_error(self.label, e, progress.spent_usd)
        else:
            ended = _read_the_answer(
                self.label, result, artifacts, self.config, progress.spent_usd,
            )
        return dataclasses.replace(
            ended, artifacts=progress.artifacts, prices=progress.prices,
            spent_usd=progress.spent_usd, sandbox_backend=progress.sandbox_backend,
        )

    async def _ask(self, progress: _Progress) -> tuple[AgentResult, TaskArtifacts]:
        orch_config = self.build_orch_config()
        progress.prices = orch_config.prices
        progress.sandbox_backend = bind_cell_sandbox_backend(orch_config)
        if progress.sandbox_backend == 'refused':
            raise SandboxUnavailable(
                f'architect eval {self.label}: the sandbox is enabled but backend='
                f'{orch_config.sandbox.backend!r} resolved to no available OS sandbox; '
                'refusing to run the architect unconfined',
                should_escalate=False, backend_state=orch_config.sandbox.backend,
            )
        artifacts = progress.artifacts = self.deps.open_artifacts(self.worktree)
        pre = self.task['pre_task_commit']
        task_def = self.task.get('task_definition', {})
        artifacts.init(
            self.task['id'], task_def.get('title', ''), task_def.get('description', ''),
            base_commit=pre,
        )
        prompt = await self.deps.build_prompt(orch_config, task_def, self.worktree, pre)

        ceiling_secs = self.timeout_minutes * 60
        wall_clock_only = _wall_clock_only(self.config)
        backstop_secs = ceiling_secs + WALL_CLOCK_WIND_DOWN_SECS if wall_clock_only else ceiling_secs

        async def timed_attempt(**kwargs: Any) -> AgentResult:
            """One attempt bounded by the operator's timeout, its spend banked as it returns.

            A wall-clock-only CLI's own timeout is that same ceiling, so it ends
            the cell as the architect's timeout. This clock waits its wind-down
            too (``agents/invoke.py::WALL_CLOCK_WIND_DOWN_SECS``), so that
            watchdog fires first and its spend is banked; this clock is only a
            backstop for a CLI whose watchdog never returns.
            """
            result = await asyncio.wait_for(self.deps.invoke(**kwargs), timeout=backstop_secs)
            progress.spent_usd += coerce_cost_usd(result.cost_usd)
            if result.timed_out and wall_clock_only:
                raise TimeoutError
            return result

        dispatch = architect_invocation(
            self.task, self.config, prompt, self.worktree, orch_config, ceiling_secs=ceiling_secs,
        )
        if dispatch.write_set is not None:
            _ensure_carve_outs(dispatch.write_set, self.label)
        try:
            result = await self.deps.cap_retry(
                self.usage_gate,
                f'Architect eval {self.label}',
                invoke_fn=timed_attempt,
                backend=self.config.backend,
                work_class=_RESERVE_CLASS,
                **dispatch.kwargs,
            )
        finally:
            if dispatch.write_set is not None:
                # Shielded as the workflow's relay is
                # (workflow.py::TaskWorkflow._deliver_markup_outboxes): a
                # cancellation that arrives while the job is still queued
                # must not drop the cell's spooled entries.
                await asyncio.shield(
                    asyncio.to_thread(_deliver_plan_tools_outbox, artifacts, self.label),
                )
        return result, artifacts


def _ensure_carve_outs(write_set: WriteSet, label: str) -> None:
    """Pre-create the write set's carve-outs outside the sandbox; WARN for each that could not be.

    The cell's counterpart of what ``agent_preparation.py::prepare_launch``
    does for a live launch, and like it best-effort for the claude carve-outs only: a missing one
    costs the one capability that writes beneath it, not the cell. A codex
    candidate's codex-home rows are fail-loud
    (``agents/write_set.py::ensure_codex_home``): their ``OSError`` propagates
    and ends the cell as a harness error.
    """
    for failed_path in ensure_sandbox_dirs(write_set):
        logger.warning(
            f'Architect eval {label}: could not pre-create {failed_path} outside the '
            'sandbox, so the backend drops this carve-out and writes beneath it '
            'fail with EACCES'
        )


def _deliver_plan_tools_outbox(artifacts: TaskArtifacts, label: str) -> None:
    """File what the sandboxed architect's plan-tools spooled; never masks the cell's outcome.

    Run on a worker thread: the delivery files through the door's blocking
    entry (``escalation/filing.py::EscalationFiler.file_blocking``), which
    refuses a thread running an event loop. ``_ArchitectCall._ask`` awaits it
    under ``asyncio.shield``, so a cancellation cannot skip a queued job: it
    runs to completion, and the default executor's shutdown waits for it.
    """
    try:
        deliver_markup_outbox(artifacts)
    except Exception:
        logger.warning(
            f'Architect eval {label}: delivering the plan-tools markup outbox failed',
            exc_info=True,
        )


def eval_write_set(worktree: Path, *, task_id: str, backend: Backend = Backend.CLAUDE) -> WriteSet:
    """An eval dispatch's write set: its worktree, with the meta root as its task root.

    The architect's and the shadow steward's confined dispatches share it.
    *backend* is the candidate's parsed backend (codex adds its codex-home rows).
    """
    return compute_write_set(
        worktree, task_id=task_id, task_root=meta_root_for_worktree(worktree), backend=backend,
    )


class ArchitectDispatch(NamedTuple):
    """The eval architect's invocation kwargs, and the write set its sandbox grants (None when unconfined)."""

    kwargs: dict[str, Any]
    write_set: WriteSet | None


def _wall_clock_only(config: EvalConfig) -> bool:
    return parse_backend(config.backend) in WALL_CLOCK_ONLY_BACKENDS


def architect_invocation(
    task: dict, config: EvalConfig, prompt: str, worktree: Path,
    orch_config: OrchestratorConfig, *, ceiling_secs: float,
) -> ArchitectDispatch:
    """This candidate's architect invocation, scoped to plan-tools alone, under the cell's sandbox.

    The isolation is ``architect_eval_isolation``'s, spread unchanged. The
    write set is derived as ``workflow.py::TaskWorkflow._invoke`` derives a
    workflow cell's, the full contract set (with the codex-home rows for a codex
    candidate), and only for a confined cell.
    The env takes three layers in the order
    ``workflow.py::TaskWorkflow._build_agent_env`` merges them, each winning
    over the one before: the sandbox_tool_env redirect (sandboxed cells only),
    the candidate's env_overrides, then the fixture project's
    ``role_env_overrides['architect']``. A candidate on a wall-clock-only
    backend (``agents/invoke.py::WALL_CLOCK_ONLY_BACKENDS``) is handed
    *ceiling_secs*, the cell's ceiling, as ``timeout_seconds``; a claude one is not.
    """
    isolation = architect_eval_isolation(orch_config, worktree)
    confined = isolation['sandbox_modules'] is not None
    write_set = eval_write_set(
        worktree, task_id=str(task['id']), backend=parse_backend(config.backend),
    ) if confined else None
    tool_env = sandbox_tool_env(write_set) if write_set is not None else {}
    invocation: dict[str, Any] = {
        'prompt': prompt,
        'system_prompt': ARCHITECT.system_prompt,
        'cwd': worktree,
        'model': config.model,
        'max_turns': task.get('max_architect_turns', 50),
        'max_budget_usd': config.max_budget_usd,
        'allowed_tools': ARCHITECT.allowed_tools or None,
        'disallowed_tools': ARCHITECT.disallowed_tools or None,
        'effort': config.effort or 'high',
        'env_overrides': {
            **tool_env,
            **(config.env_overrides or {}),
            **orch_config.role_env_overrides.get(ARCHITECT.name, {}),
        } or None,
        **isolation,
    }
    if write_set is not None:
        invocation['sandbox_extras'] = [str(p) for p in write_set.writable_paths()]
    if _wall_clock_only(config):
        invocation['timeout_seconds'] = ceiling_secs
    return ArchitectDispatch(invocation, write_set)


def _read_the_answer(
    label: str,
    result: AgentResult,
    artifacts: TaskArtifacts,
    config: EvalConfig,
    spent_usd: float,
) -> _Exit:
    usage = ArchitectUsage.of(result)
    refusal = _refusal(label, result, config, spent_usd)
    try:
        plan = artifacts.read_plan() or {}
    except Exception as e:
        logger.error(f'Architect eval {label} failed: {e}')
        return _Exit(EvalOutcome.BLOCKED, {}, usage, refusal or _harness_marker(e, spent_usd))
    return _Exit(EvalOutcome.DONE if result.success else EvalOutcome.BLOCKED, plan, usage, refusal)


def _refusal(
    label: str, result: AgentResult, config: EvalConfig, spent_usd: float,
) -> Unmeasured | None:
    """The transport refusal behind *result*, carrying every attempt's spend."""
    try:
        refused = classify_unmeasured(
            result, stage=MeasurementStage.ARCHITECT, backend=config.backend,
        )
    except Exception:
        logger.warning(
            f'invocation-error classification raised for {label}; leaving the cell unmarked',
            exc_info=True,
        )
        return None
    return dataclasses.replace(refused, cost_usd=spent_usd) if refused is not None else None


def _timed_out(label: str, timeout_minutes: float, spent_usd: float) -> _Exit:
    logger.error(f'Architect eval {label} timed out after {timeout_minutes}m')
    marker = Unmeasured(
        MeasurementStage.ARCHITECT, UnmeasuredCause.TIMEOUT,
        f'no answer within {timeout_minutes}m', cost_usd=spent_usd,
    )
    return _Exit(EvalOutcome.TIMEOUT, {}, unmeasured=marker)


def _cap_exhausted(
    label: str,
    exc: AllAccountsCappedException,
    artifacts: TaskArtifacts | None,
    spent_usd: float,
) -> _Exit:
    logger.error(
        f'Architect eval {label}: all accounts capped after {exc.retries} retries '
        f'({exc.elapsed_secs:.1f}s) — giving up on this cell after the shared '
        f'cap-wait bound; recorded as cap_tainted'
    )
    marker = Unmeasured(
        MeasurementStage.ARCHITECT, UnmeasuredCause.CAP_EXHAUSTED,
        clip_reason(str(exc)), cost_usd=spent_usd,
    )
    return _Exit(EvalOutcome.BLOCKED, _reread_plan(label, artifacts), unmeasured=marker)


def _reread_plan(label: str, artifacts: TaskArtifacts | None) -> dict:
    """A plan written before the pool ran dry, or ``{}``; never a raise."""
    if artifacts is None:
        return {}
    try:
        return artifacts.read_plan() or {}
    except Exception:
        logger.warning(
            f'plan re-read after cap exhaustion failed for {label}; cell stays unmeasurable',
            exc_info=True,
        )
        return {}


def _harness_error(label: str, exc: Exception, spent_usd: float) -> _Exit:
    logger.error(f'Architect eval {label} failed: {exc}')
    return _Exit(EvalOutcome.BLOCKED, {}, unmeasured=_harness_marker(exc, spent_usd))


def _harness_marker(exc: Exception, spent_usd: float) -> Unmeasured:
    return Unmeasured(
        MeasurementStage.ARCHITECT, UnmeasuredCause.HARNESS_ERROR,
        exception_reason(exc), cost_usd=spent_usd,
    )


def _read_declines(
    artifacts: TaskArtifacts | None, label: str,
) -> Mapping[str, dict | None]:
    """The decline artifacts, read while the meta root still exists; never a raise."""
    try:
        return read_decline_artifacts(artifacts)
    except Exception:
        logger.warning(
            f'decline-artifact read failed for {label}; the cell keeps its '
            f'plan-derived terminal kind',
            exc_info=True,
        )
        return {}


def _architect_cost(
    usage: ArchitectUsage,
    *,
    model: str,
    prices: dict[str, Any] | None,
    spent_usd: float,
    cli_cost_untrusted: bool,
) -> tuple[float, str]:
    """The architect component's ``(cost_usd, cost_source)`` per Invariant P5."""
    tokens = usage.tokens
    if tokens == TokenUsage() and not spent_usd:
        return 0.0, 'cli'
    return resolve_cost_usd(
        tokens, model=model, prices=prices,
        cli_cost_usd=spent_usd, cli_cost_untrusted=cli_cost_untrusted,
    )


class PlanScoring(StrEnum):
    TAINTED = 'tainted'
    FLOORED = 'floored'
    JUDGE = 'judge'


def classify_attempt(attempt: ArchitectAttempt) -> PlanScoring:
    """How the attempt's plan is scored: excluded, structural floor, or LLM judge."""
    never_asked = (
        attempt.unmeasured is not None
        and attempt.unmeasured.cause not in CANDIDATE_ATTRIBUTABLE_CAUSES
    )
    scorable = is_scorable_plan(attempt.plan)
    if never_asked and not scorable:
        return PlanScoring.TAINTED
    if never_asked or not scorable:
        return PlanScoring.FLOORED
    return PlanScoring.JUDGE


@dataclass(frozen=True)
class PlanJudgement:
    """The plan judge's outcome; ``blind`` when it had no reference diff, and
    ``reached`` unless it raised, which leaves whether it was ever called unknown."""

    outcome: Scored[PlanQualityVerdict] | Unmeasured
    blind: bool
    reached: bool = True

    def __post_init__(self) -> None:
        if not self.reached and isinstance(self.outcome, Scored):
            raise ValueError('a scored plan judgement was necessarily reached')


async def read_reference_diff(task: dict, deps: ArchitectEvalDeps) -> str:
    """The fixture's landed diff, or ``''`` when there is none to read."""
    post = (task.get('reference') or {}).get('post_task_commit')
    if not post:
        logger.warning(
            f"Architect eval {task['id']}: fixture carries no "
            f'reference.post_task_commit, so NO reference diff is available'
        )
        return ''
    try:
        return await deps.read_reference_diff(
            Path(task['project_root']), task['pre_task_commit'], post,
        )
    except Exception as e:
        logger.warning(f"reference diff failed for {task['id']}: {e}")
        return ''


async def judge_plan(
    plan: dict, reference_diff: str, task: dict, deps: ArchitectEvalDeps,
    *, usage_gate: UsageGate | None,
) -> PlanJudgement:
    """Ask the plan judge on the cell's *usage_gate*; a raise becomes an ``Unmeasured`` with unknown spend."""
    blind = not reference_diff
    if blind:
        logger.warning(
            f"Architect eval {task['id']}: invoking the plan judge with an EMPTY "
            f'reference diff — no ground truth to grade against'
        )
    try:
        outcome = await deps.judge(plan, reference_diff, task, usage_gate=usage_gate)
    except Exception as e:
        logger.warning(
            f"plan judge raised for {task['id']}; degrading to structural floor",
            exc_info=True,
        )
        raised = Unmeasured(
            MeasurementStage.JUDGE, UnmeasuredCause.RAISED,
            exception_reason(e), cost_usd=0.0,
        )
        return PlanJudgement(raised, blind=blind, reached=False)
    return PlanJudgement(outcome, blind=blind)


@dataclass(frozen=True)
class _JudgeShare:
    plan_quality: float | None = None
    unmeasured: Unmeasured | None = None
    invocations: int = 0
    cost_usd: float = 0.0
    without_reference: bool = False


def _judge_share(judgement: PlanJudgement) -> _JudgeShare:
    outcome = judgement.outcome
    if isinstance(outcome, Scored):
        return _JudgeShare(
            plan_quality=outcome.value.plan_quality, invocations=1,
            cost_usd=outcome.cost_usd, without_reference=judgement.blind,
        )
    if not judgement.reached:
        return _JudgeShare(unmeasured=outcome)
    return _JudgeShare(unmeasured=outcome, invocations=1, cost_usd=outcome.cost_usd)


def _plan_quality(
    plan: dict, scoring: PlanScoring, share: _JudgeShare,
) -> float | None:
    if scoring is PlanScoring.TAINTED:
        return None
    if share.plan_quality is not None:
        return share.plan_quality
    return score_plan_structure(plan)


def assemble_metrics(
    attempt: ArchitectAttempt,
    scoring: PlanScoring,
    judgement: PlanJudgement | None,
) -> EvalMetrics:
    """The persisted metrics of one architect cell; pure."""
    if (scoring is PlanScoring.JUDGE) != (judgement is not None):
        raise ValueError(
            f'a {scoring.value} architect cell takes a judgement exactly when it '
            f'was judged; got {judgement!r}'
        )
    share = _judge_share(judgement) if judgement is not None else _JudgeShare()
    plan = attempt.plan
    usage = attempt.usage
    duration_secs = usage.duration_ms / 1000
    records = [
        u.to_record() for u in (attempt.unmeasured, share.unmeasured) if u is not None
    ]
    return EvalMetrics(
        plan_quality=_plan_quality(plan, scoring, share),
        role_under_test=RoleUnderTest.ARCHITECT,
        terminal_kind=resolve_terminal_kind(plan, attempt.declines),
        replay_frame=REPLAY_FRAME_ID,
        sandbox_backend=attempt.sandbox_backend,
        tests_pass=None,
        plan_steps=len(plan.get('steps') or []),
        cost_usd=attempt.cost_usd + share.cost_usd,
        cost_source=compose_cost_source(
            attempt.cost_source, secondary_cost_usd=share.cost_usd,
        ),
        input_tokens=usage.input_tokens,
        output_tokens=usage.output_tokens,
        cli_cost_untrusted=attempt.cli_cost_untrusted,
        endpoint_kind=attempt.endpoint_kind,
        cache_read_tokens=usage.cache_read_tokens,
        cache_create_tokens=usage.cache_create_tokens,
        turns_used=usage.turns,
        tokens_per_second=(
            round(usage.output_tokens / duration_secs, 2) if duration_secs > 0 else 0.0
        ),
        workflow_duration_ms=usage.duration_ms,
        invocation_errors=records or None,
        cap_tainted=scoring is PlanScoring.TAINTED,
        judge_cost_usd=share.cost_usd,
        judge_invocations=share.invocations,
        judged_without_reference=share.without_reference,
    )


def log_architect_cell(
    label: str, scoring: PlanScoring, metrics: EvalMetrics, wall_clock_ms: int,
) -> None:
    """The scoring route's WARNING, if any, then the cell's completion line."""
    records: list[UnmeasuredRecord] = metrics.invocation_errors or []
    if scoring is PlanScoring.TAINTED:
        logger.warning(
            f'Architect eval {label}: invocation refused with no scorable plan '
            f'artifact ({records[0]}) — plan judge skipped, plan_quality=None, '
            f'cell marked cap_tainted (NOT scored 0.0)'
        )
    elif scoring is PlanScoring.FLOORED and metrics.plan_steps:
        logger.warning(
            f'Architect eval {label}: invocation refused ({records[0]}) but a plan '
            f'artifact exists — LLM judge skipped, scored on the structural floor '
            f'({metrics.plan_quality}), NOT tainted'
        )
    elif scoring is PlanScoring.FLOORED:
        logger.warning(
            f'Architect eval {label}: architect ran successfully but produced no '
            f'scorable plan — plan judge skipped, scored on the structural floor '
            f'({metrics.plan_quality}), NOT tainted'
        )
    errors_tag = 'cap_tainted' if metrics.cap_tainted else 'invocation_errors'
    logger.info(
        f'Architect eval complete: {label} → plan_quality={metrics.plan_quality} '
        f'({wall_clock_ms / 1000:.1f}s, ${metrics.cost_usd:.2f} incl. '
        f'${metrics.judge_cost_usd:.2f} judge)'
        + (f' [{errors_tag}: {metrics.invocation_errors}]' if records else '')
        + (' [judged_without_reference]' if metrics.judged_without_reference else '')
        + f' [terminal_kind={metrics.terminal_kind}]'
    )
