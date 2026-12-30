"""The shadow steward's invocation and one shadow L0 run: production's steward, confined to a recording escalation server.

``steward_shadow_isolation`` is the one producer of the isolation-bearing
kwargs. ``steward_shadow_invocation`` spreads them unchanged, and
``shadow_isolation.py::steward_eval_leg`` probes them, so the probe a steward
cell is gated on reads what the cell dispatches. Modelled on
``architect_eval.py::architect_eval_isolation`` / ``architect_invocation``.

``run_steward_l0`` runs one steward cell's L0 in its lineage's eval worktree:
production's briefing choice and builders, the shadow invocation, and a
measurement of what the arm did (``shadow_steward.py::StewardCellResult``).

Rationale: ``plans/live-shadow-eval-prd.md`` §"Steward shape (task 5820)".
"""

from __future__ import annotations

import json
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Protocol

from shared.cli_invoke import (
    BUDGET_EXHAUSTED_SUBTYPE,
    AgentResult,
    AllAccountsCappedException,
    invoke_with_cap_retry,
)
from shared.process_cost import next_resume_prior
from shared.usage_gate import UsageGate

from orchestrator.agents.briefing import BriefingAssembler
from orchestrator.agents.invocation_scope import invocation_scope
from orchestrator.agents.invoke import invoke_agent
from orchestrator.agents.roles import STEWARD
from orchestrator.agents.steward_digest import (
    EarlierAttempts,
    HandledL0,
    StewardBriefingChoice,
    choose_steward_briefing,
)
from orchestrator.agents.write_set import sandbox_tool_env
from orchestrator.artifacts import TaskArtifacts
from orchestrator.config import OrchestratorConfig
from orchestrator.evals.architect_eval import eval_write_set
from orchestrator.evals.configs import EvalConfig
from orchestrator.evals.live_fixture import build_live_fixture, live_verify_commands
from orchestrator.evals.shadow_invocation import SHADOW_PROFILE, build_shadow_orch_config
from orchestrator.evals.snapshots import read_worktree_head
from orchestrator.mcp.escalation_recorder import (
    SERVER_NAME,
    clear_served,
    read_recorded_calls,
    recorder_server_entry,
    require_served,
    write_recorder_snapshot,
)
from orchestrator.run_store import ShadowCell
from orchestrator.shadow_run_contract import RunEnd
from orchestrator.shadow_steward import (
    RecordedCall,
    StewardCellResult,
    recorded_action,
    write_steward_result,
)
from orchestrator.shadow_types import ShadowShape, StewardAction
from orchestrator.steward_session_mode import parse_session_mode
from orchestrator.task_verify_dispatch import TaskVerifyPort
from orchestrator.workflow_types import (
    StewardL0,
    StewardOutcome,
    StewardReescalatedL1,
    StewardResolved,
)

__all__ = [
    'StewardBriefings',
    'StewardL0Outcome',
    'StewardL0Run',
    'StewardRecordPaths',
    'run_steward_l0',
    'steward_record_paths',
    'steward_shadow_invocation',
    'steward_shadow_isolation',
]


@dataclass(frozen=True)
class StewardRecordPaths:
    """Where one cell's recording server appends its calls and reads its L0 snapshot, beside the cell's fixture."""

    calls: Path
    snapshot: Path
    fixture: Path


def steward_record_paths(worktree: Path, cell_id: str) -> StewardRecordPaths:
    """The cell's record under the worktree's meta root, which the sandbox grants and cell release removes.

    Keyed per cell, so the L0s one lineage worktree handles never share a record.
    """
    cell_dir = TaskArtifacts.meta_root_for(worktree.parent, worktree.name) / 'steward-shadow' / cell_id
    return StewardRecordPaths(
        calls=cell_dir / 'calls.jsonl',
        snapshot=cell_dir / 'snapshot.json',
        fixture=cell_dir / 'fixture.json',
    )


def steward_shadow_isolation(
    orch_config: OrchestratorConfig, worktree: Path, *, cell_id: str,
) -> dict[str, Any]:
    """The isolation-bearing kwargs of a shadow steward dispatch.

    The sandbox is forced on whenever the shadow config enables one, although
    production's steward is unsandboxed: the shadow arm must not reach the
    host. Its only MCP server is the cell's recorder, strictly scoped.
    """
    paths = steward_record_paths(worktree, cell_id)
    return {
        'sandbox_modules': [] if orch_config.sandbox.enabled else None,
        'mcp_config': {'mcpServers': {SERVER_NAME: recorder_server_entry(paths.calls, paths.snapshot)}},
        'strict_mcp_config': True,
    }


def steward_shadow_invocation(
    orch_config: OrchestratorConfig,
    *,
    prompt: str,
    model: str,
    effort: str,
    max_turns: int,
    max_budget_usd: float,
    worktree: Path,
    cell_id: str,
    resume_session_id: str | None,
    resume_prior_total_cost_usd: float | None,
) -> dict[str, Any]:
    """The shadow steward's agent kwargs: production's steward role under the shadow isolation.

    A confined dispatch is granted the eval write set ``architect_invocation``
    derives, and gets the sandbox tool env that redirects tool caches into it.
    The resume pair is passed only when there is a session to resume, as
    ``TaskSteward`` passes it.
    """
    isolation = steward_shadow_isolation(orch_config, worktree, cell_id=cell_id)
    scope = invocation_scope(orch_config, STEWARD)
    invocation: dict[str, Any] = {
        'prompt': prompt,
        'system_prompt': STEWARD.system_prompt,
        'cwd': worktree,
        'model': model,
        'effort': effort,
        'max_turns': max_turns,
        'max_budget_usd': max_budget_usd,
        'allowed_tools': STEWARD.allowed_tools or None,
        'disallowed_tools': STEWARD.disallowed_tools or None,
        'claude_md_in_system_prompt': scope.claude_md_in_system_prompt,
        'codex_auth': scope.codex_auth,
        **isolation,
    }
    if isolation['sandbox_modules'] is not None:
        write_set = eval_write_set(worktree, task_id=worktree.name)
        invocation['sandbox_extras'] = [str(path) for path in write_set.writable_paths()]
        invocation['env_overrides'] = sandbox_tool_env(write_set) or None
    if resume_session_id is not None:
        invocation['resume_session_id'] = resume_session_id
        if resume_prior_total_cost_usd is not None:
            invocation['resume_prior_total_cost_usd'] = resume_prior_total_cost_usd
    return invocation


class StewardBriefings(Protocol):
    """Production's steward briefing builders (``agents/briefing.py::BriefingAssembler``)."""

    async def build_steward_initial_prompt(
        self, task: dict, escalation: dict, pending_escalations: list[dict], worktree: Path,
        *, handled: tuple[HandledL0, ...], earlier_attempts: EarlierAttempts,
    ) -> str: ...

    async def build_steward_continuation_prompt(self, task: dict, escalation: dict) -> str: ...


ReadHead = Callable[[Path], Awaitable[str | None]]


@dataclass(frozen=True)
class StewardL0Run:
    """One steward cell's L0, to run in its lineage's worktree with what the lineage carries."""

    cell: ShadowCell
    l0: StewardL0
    candidate: EvalConfig
    worktree: Path
    carried_session_id: str | None
    carried_total_usd: float | None
    handled: tuple[HandledL0, ...]

    def __post_init__(self) -> None:
        if self.cell.shape is not ShadowShape.STEWARD:
            raise ValueError(
                f'StewardL0Run: cell {self.cell.cell_id} is a {self.cell.shape.value!r} cell, '
                f'not a steward cell'
            )
        if self.cell.escalation_id != self.l0.escalation_id:
            raise ValueError(
                f'StewardL0Run: cell {self.cell.cell_id} shadows {self.cell.escalation_id!r}, '
                f'not the L0 {self.l0.escalation_id!r} it was handed'
            )
        _turn_cap_of(self.cell, self.candidate)


def _turn_cap_of(cell: ShadowCell, candidate: EvalConfig) -> int:
    """The turn cap a steward arm runs at: production's routed cap, carried on its candidate."""
    if candidate.max_turns is None:
        raise ValueError(
            f'StewardL0Run: cell {cell.cell_id} candidate {candidate.name!r} carries no max_turns; '
            f'a steward arm is built by shadow_steward.py::steward_arm_config'
        )
    return candidate.max_turns


@dataclass(frozen=True)
class StewardL0Outcome:
    """How one shadow L0 run ended, and what its lineage carries to the next."""

    end: RunEnd
    result: StewardCellResult | None
    result_path: Path | None
    session_id: str | None
    reported_total_usd: float | None
    handled_entry: HandledL0 | None


def _handled_entry(l0: StewardL0, calls: tuple[RecordedCall, ...], action: StewardAction) -> HandledL0 | None:
    """The digest entry a fresh-arm lineage gains for an L0 its arm concluded."""
    outcome: StewardOutcome
    match action:
        case StewardAction.RESOLVE | StewardAction.DISMISS:
            resolves = [call for call in calls if call.tool == 'resolve_issue']
            outcome = StewardResolved(resolution_text=str(resolves[-1].arguments.get('resolution', '')))
        case StewardAction.ESCALATE:
            outcome = StewardReescalatedL1(esc_id=f'{SERVER_NAME}-recorder:{l0.escalation_id}')
        case StewardAction.NONE:
            return None
    return HandledL0(
        escalation_id=l0.escalation_id,
        category=str(l0.escalation.get('category') or ''),
        outcome=outcome,
    )


def _ending_of(result: AgentResult) -> str:
    """How the agent's final attempt ended: its success, subtype and last stderr line."""
    stderr_lines = result.stderr.strip().splitlines()
    last_stderr = stderr_lines[-1][:200] if stderr_lines else ''
    return f'success={result.success} subtype={result.subtype!r} stderr={last_stderr!r}'


async def _prompt(
    briefing: StewardBriefings, choice: StewardBriefingChoice, l0: StewardL0, worktree: Path,
) -> str:
    task, escalation = dict(l0.task), dict(l0.escalation)
    if not choice.initial:
        return await briefing.build_steward_continuation_prompt(task=task, escalation=escalation)
    return await briefing.build_steward_initial_prompt(
        task=task,
        escalation=escalation,
        pending_escalations=[dict(record) for record in l0.pending_escalations],
        worktree=worktree,
        handled=choice.handled,
        earlier_attempts=choice.earlier_attempts,
    )


async def _verified(
    verify: TaskVerifyPort, worktree: Path, config: OrchestratorConfig, fixture_id: str,
    base_sha: str, read_head: ReadHead,
) -> tuple[bool, bool | None]:
    """(committed, verify_passed): the shadow gate runs only on a worktree the arm committed to."""
    head = await read_head(worktree)
    if head is None or head == base_sha:
        return False, None
    verdict = await verify(
        worktree, config, [], attempt_id=1, task_id=fixture_id, archive_root=None,
    )
    return True, verdict.passed


async def run_steward_l0(
    request: StewardL0Run,
    *,
    base_config: OrchestratorConfig,
    usage_gate: UsageGate | None,
    results_dir: Path,
    invoke_fn: Callable[..., Awaitable[AgentResult]] = invoke_agent,
    verify: TaskVerifyPort = SHADOW_PROFILE.task_gate,
    read_head: ReadHead = read_worktree_head,
    briefing_factory: Callable[[OrchestratorConfig], StewardBriefings] = BriefingAssembler,
) -> StewardL0Outcome:
    """Run the cell's arm on its L0 and measure it; an exhausted pool ends the run on the usage cap.

    A recorder that never served its tool table fails the run with
    ``RecorderNeverServed`` rather than reading as a give-up.
    No cost store is passed, so the shadow writes no production invocation row.
    """
    cell, l0, worktree = request.cell, request.l0, request.worktree
    arm = parse_session_mode(cell.candidate)
    paths = steward_record_paths(worktree, cell.cell_id)
    fixture = build_live_fixture(
        dict(l0.task),
        base_sha=cell.base_sha,
        project_root=base_config.project_root,
        plan=None,
        verify_commands=live_verify_commands(cell.project_id),
        shape=ShadowShape.STEWARD,
        cell_id=cell.cell_id,
    )
    paths.fixture.parent.mkdir(parents=True, exist_ok=True)
    paths.fixture.write_text(json.dumps(fixture, indent=2))
    config = build_shadow_orch_config(request.candidate, fixture, base_config)
    write_recorder_snapshot(paths.snapshot, l0.escalation, l0.pending_escalations)

    choice = choose_steward_briefing(
        arm,
        carried_session_id=request.carried_session_id,
        handled=request.handled,
        earlier_attempts=EarlierAttempts(),
    )
    briefing = briefing_factory(config)
    armed_prior = request.carried_total_usd if choice.resume_session_id is not None else None
    kwargs = steward_shadow_invocation(
        config,
        prompt=await _prompt(briefing, choice, l0, worktree),
        model=request.candidate.model,
        effort=request.candidate.effort or base_config.effort.steward,
        max_turns=_turn_cap_of(cell, request.candidate),
        max_budget_usd=base_config.budgets.steward,
        worktree=worktree,
        cell_id=cell.cell_id,
        resume_session_id=choice.resume_session_id,
        resume_prior_total_cost_usd=armed_prior,
    )

    async def build_prompt() -> str:
        fresh = StewardBriefingChoice(
            initial=True, resume_session_id=None, handled=choice.handled,
            earlier_attempts=choice.earlier_attempts,
        )
        return await _prompt(briefing, fresh, l0, worktree)

    async def invoke_with_unserved_recorder(**invoke_kwargs: Any) -> AgentResult:
        clear_served(paths.calls)
        return await invoke_fn(**invoke_kwargs)

    try:
        result = await invoke_with_cap_retry(
            usage_gate,
            f'Shadow steward cell {cell.cell_id} ({arm})',
            invoke_fn=invoke_with_unserved_recorder,
            backend=request.candidate.backend,
            build_prompt=build_prompt,
            resume_delivers_prompt=True,
            timeout_seconds=base_config.timeouts.steward,
            **kwargs,
        )
    except AllAccountsCappedException:
        return StewardL0Outcome(
            end=RunEnd.USAGE_CAP, result=None, result_path=None,
            session_id=None, reported_total_usd=None, handled_entry=None,
        )

    require_served(paths.calls, agent_ended=_ending_of(result))
    calls = read_recorded_calls(paths.calls)
    action = recorded_action(calls)
    committed, verify_passed = await _verified(
        verify, worktree, config, fixture['id'], cell.base_sha, read_head,
    )
    measured = StewardCellResult(
        escalation_id=l0.escalation_id,
        arm=arm,
        production_mode=l0.production_mode,
        cost_usd=result.cost_usd,
        turns=result.turns,
        duration_ms=result.duration_ms,
        budget_killed=result.subtype == BUDGET_EXHAUSTED_SUBTYPE,
        fresh_fallbacks=result.resume_fallbacks,
        resumed_session=choice.resume_session_id is not None,
        action=action,
        calls=calls,
        committed=committed,
        verify_passed=verify_passed,
        served_model=result.model_id,
    )
    result_path = results_dir / f'steward-{cell.cell_id}.json'
    write_steward_result(result_path, measured)
    session_id = result.session_id or None
    return StewardL0Outcome(
        end=RunEnd.COMPLETED,
        result=measured,
        result_path=result_path,
        session_id=session_id,
        reported_total_usd=None if session_id is None else next_resume_prior(
            armed_session_id=choice.resume_session_id,
            armed_prior_usd=armed_prior,
            result_session_id=session_id,
            result_reported_total_usd=result.reported_total_cost_usd,
        ),
        handled_entry=_handled_entry(l0, calls, action),
    )
