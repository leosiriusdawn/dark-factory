"""The B+H integration gate: PRD boundary rows run live beside a real production workflow (task 5388).

``plans/live-shadow-eval-prd.md`` §Boundary tests, rows 1, 3, 4, 7, 8, 13, 14
and 15, and the implementer open timing of the 2026-11-25 amendment. Row 7 is
bound by Leo's 2026-11-25 ruling: a capped cell waits and resumes like
production through the borrowed gate, and is excluded only when the cap-wait
sanity bound is spent or a provider refuses it on a limit. Every row runs
production to its end, then joins the coordinator, and holds production's
TaskReport equal to the same run with no coordinator at all: a shadow cell
never changes the production slot it shadows.

The rig is ``_shadow_live_rig.py``: a real eval-mode production workflow and
the real coordinator, runner, stores and worktrees; only the agent subprocess
is faked.
"""

from __future__ import annotations

import ast
import asyncio
import contextlib
import json
from collections.abc import AsyncIterator, Mapping
from datetime import timedelta
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock

import pytest
import pytest_asyncio
from _briefing_helpers import MEMORY_TRANSPORT
from _codex_login_fixture import write_chatgpt_login
from _eval_config_lookup import named_eval_config
from _merge_intake_fixtures import (
    RecordingLifecycle,
    build_intake,
    fresh_request,
    settled,
)
from _shadow_live_rig import (
    CANDIDATES,
    HELD_STATES,
    ONE_STEP_ACTION,
    POOL_TOKENS,
    TASK_ID,
    ImplementerCall,
    LiveShadow,
    WiredRun,
    cap_first_shadow_session,
    eval_root_of,
    every_shadow_session,
    fixture_id_of,
    freeze_pool,
    head_of,
    is_detached,
    is_under,
    observe_shadow_sessions,
    pool_frozen,
    probe_blocked_until,
    refs_naming,
    refs_of,
    report_of,
    saturated_host,
    shadow_config,
    tip_ref_line,
    two_account_gate,
)
from _workflow_helpers import _derive_meta_root_like_production
from shared.cli_invoke import DEFAULT_CAP_WAIT_SANITY_SECS, AllAccountsCappedException
from shared.cli_result import AgentResult
from shared.cost_store import CostStore

from orchestrator import (
    shadow_eval,
    shadow_open_policy,
    shadow_run_contract,
    shadow_scoring,
    shadow_storm_policy,
)
from orchestrator.agents import sandbox_dispatch
from orchestrator.agents.briefing import IMPLEMENTER_ACTIONS
from orchestrator.agents.codex_login import CodexAuth
from orchestrator.agents.token_pricing import TokenUsage
from orchestrator.artifacts import ImplementerIteration
from orchestrator.config import SandboxConfig
from orchestrator.evals.configs import (
    DEEPSEEK_AUTH_TOKEN_ENV,
    MIMO_AUTH_TOKEN_ENV,
    MIMO_BASE_URL_ENV,
    MINIMAX_AUTH_TOKEN_ENV,
)
from orchestrator.evals.shadow_invocation import build_shadow_orch_config
from orchestrator.evals.shadow_runner import fresh_plan
from orchestrator.event_store import EventType
from orchestrator.implementer_brief_variant import ImplementerBriefVariant
from orchestrator.merge_lane.types import MergeOutcome
from orchestrator.shadow_run_contract import CellEndReason
from orchestrator.shadow_types import ReferenceKind, ShadowCellState

pytestmark = [pytest.mark.usefixtures(
    'code_default_config', _derive_meta_root_like_production.__name__,
), pytest.mark.medium]

_MERGE_CLIENTS = frozenset({
    'enqueue_merge_request',
    'register_and_enqueue_merge_request',
    'dedupe_merge_request',
})

LANDED_SHA = 'c' * 40
POOL_RESET_IN = timedelta(hours=6)
CODEX_CANDIDATE = 'codex-gpt6.2-sol'
ONE_STEP_CANDIDATE = 'claude-sonnet-max@one-step'
WHOLE_PLAN_ACTION = IMPLEMENTER_ACTIONS[ImplementerBriefVariant.WHOLE_PLAN]
ENDPOINT_CANDIDATES = {
    'minimax-m3.1-flash-endpoint': MINIMAX_AUTH_TOKEN_ENV,
    'deepseek-v4.1-flash-endpoint': DEEPSEEK_AUTH_TOKEN_ENV,
}
PROVIDER_429 = AgentResult(
    success=False,
    output='API Error: 429 {"type":"error","error":{"type":"rate_limit_error"}}',
    api_error_status=429,
    cost_usd=0.0,
    turns=0,
    duration_ms=800,
)


@contextlib.asynccontextmanager
async def _rig(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, **options: Any,
) -> AsyncIterator[LiveShadow]:
    monkeypatch.setattr(
        MEMORY_TRANSPORT, AsyncMock(side_effect=ConnectionRefusedError(111, 'Connection refused')),
    )
    async with CostStore(tmp_path / 'costs.db') as costs:
        rig = LiveShadow(tmp_path, monkeypatch, costs, **options)
        try:
            yield rig
        finally:
            await rig.aclose()


@pytest_asyncio.fixture
async def live(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[LiveShadow]:
    async with _rig(tmp_path, monkeypatch) as rig:
        yield rig


@pytest_asyncio.fixture
async def live_three_steps(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[LiveShadow]:
    async with _rig(tmp_path, monkeypatch, plan_steps=3) as rig:
        yield rig


def _skips(wired: WiredRun) -> list[tuple[str, str]]:
    return sorted(
        (event['data']['candidate'], event['data']['reason'])
        for event in wired.events_of(EventType.shadow_cell_skipped)
    )


def _imports_of(path: Path) -> set[str]:
    """Every module and name a source file imports directly."""
    names: set[str] = set()
    for node in ast.walk(ast.parse(path.read_text())):
        if isinstance(node, ast.Import):
            names.update(alias.name for alias in node.names)
        elif isinstance(node, ast.ImportFrom):
            names.add(node.module or '')
            names.update(alias.name for alias in node.names)
    return names


@pytest.mark.asyncio
class TestOpenTiming:
    async def test_the_implementer_cell_opens_when_planning_ends_and_only_once_per_task(self, live):
        base = live.base_config(shadow_config())
        baseline = await live.baseline(base)
        wired = live.wire(base)
        live.agents.hold()

        workflow, terminal = await wired.run()
        held = await live.agents.until_held(len(CANDIDATES))
        fixtures = [json.loads((cwd.parent / 'fixture.json').read_text()) for cwd in held]
        live.agents.release()
        await wired.coordinator.join()

        assert report_of(workflow, terminal) == baseline
        assert 'architect' in live.agents.calls
        [edge] = wired.plan_reads.reads
        assert edge.task_id == TASK_ID
        assert edge.plan is not None
        cells = wired.cells()
        assert sorted(cell.candidate for cell in cells) == sorted(CANDIDATES)
        assert {cell.state for cell in cells} == {ShadowCellState.AWAITING_REFERENCE}
        assert _skips(wired) == []
        for fixture in fixtures:
            assert fixture['plan'] == {**fresh_plan(edge.plan), 'task_id': fixture['id']}

        await wired.run()
        await wired.coordinator.join()

        assert len(wired.cells()) == len(CANDIDATES)
        assert _skips(wired) == sorted((name, 'already_open') for name in CANDIDATES)


@pytest.mark.asyncio
class TestRow1EachSampledCandidateOpens:
    async def test_two_candidates_hold_two_detached_cells_at_the_task_base(self, live):
        base = live.base_config(shadow_config())
        baseline = await live.baseline(base)
        wired = live.wire(base)
        live.agents.hold()

        workflow, terminal = await wired.run()
        await live.agents.until_held(len(CANDIDATES))
        held = wired.cells(states=HELD_STATES)
        worktrees = [Path(cell.worktree_path) for cell in held if cell.worktree_path]
        heads = {head_of(path) for path in worktrees}
        detached = [is_detached(path) for path in worktrees]
        live.agents.release()
        await wired.coordinator.join()

        assert report_of(workflow, terminal) == baseline
        base_sha = wired.production.scheduler.task_data[TASK_ID]['metadata']['branch_base_sha']
        assert base_sha == wired.production.base_sha
        assert len(held) == 2
        assert len(set(worktrees)) == 2
        assert all(is_under(path, eval_root_of(wired.production)) for path in worktrees)
        assert heads == {base_sha}
        assert detached == [True, True]
        assert {cell.base_sha for cell in held} == {base_sha}
        opened = wired.events_of(EventType.shadow_cell_opened)
        assert sorted(event['data']['candidate'] for event in opened) == sorted(CANDIDATES)


@pytest.mark.asyncio
class TestRow3IsolationUnavailable:
    async def test_an_unwrapped_sandbox_opens_no_cell_and_pauses_nothing(self, live):
        base = live.base_config(shadow_config(), sandbox=SandboxConfig(enabled=True, backend='none'))
        sandbox_dispatch.set_backend(base.sandbox.backend)
        baseline = await live.baseline(base)
        wired = live.wire(base, isolation=None)

        workflow, terminal = await wired.run()
        await wired.coordinator.join()

        assert report_of(workflow, terminal) == baseline
        assert wired.cells() == []
        assert _skips(wired) == sorted((name, 'isolation_unavailable') for name in CANDIDATES)
        assert wired.coordinator.storm_state().paused is False


@pytest.mark.asyncio
class TestRow8HostSaturated:
    async def test_a_saturated_host_skips_the_cell_and_production_proceeds(self, live):
        psi, sample = saturated_host()
        base = live.base_config(shadow_config(), psi=psi)
        baseline = await live.baseline(base)
        wired = live.wire(base, host=sample)

        workflow, terminal = await wired.run()
        await wired.coordinator.join()

        assert report_of(workflow, terminal) == baseline
        assert wired.cells() == []
        assert _skips(wired) == sorted((name, 'host_saturated') for name in CANDIDATES)


@pytest.mark.asyncio
class TestRow13NeverReachesTheMergeLane:
    async def test_a_cell_that_ran_left_only_its_tip_ref_no_merge_request_and_no_lane_worktree(self, live):
        base = live.base_config(shadow_config(CANDIDATES[0]))
        baseline = await live.baseline(base)
        wired = live.wire(base)

        workflow, terminal = await wired.run()
        await wired.coordinator.join()

        assert report_of(workflow, terminal) == baseline
        [cell] = wired.cells()
        assert cell.state is ShadowCellState.AWAITING_REFERENCE
        refs = refs_of(wired.production.repo)
        assert refs_naming(wired.production.repo, cell) == [tip_ref_line(cell)]
        assert fixture_id_of(cell) not in refs
        assert wired.events_of(EventType.merge_queued) == []
        assert wired.production.merge_queue.empty()
        assert cell.worktree_path is not None
        lane_base = wired.production.git_ops.worktree_base
        assert Path(cell.worktree_path).parent != lane_base
        assert not is_under(Path(cell.worktree_path), lane_base)


@pytest.mark.parametrize(
    'module',
    [shadow_eval, shadow_open_policy, shadow_storm_policy, shadow_run_contract, shadow_scoring],
    ids=lambda module: module.__name__.rpartition('.')[2],
)
def test_row_13_the_coordinator_and_its_policy_modules_import_no_merge_client(module):
    imported = _imports_of(Path(module.__file__))

    assert not {name for name in imported if name.startswith('orchestrator.merge_lane')}
    assert not imported & _MERGE_CLIENTS


async def _failing_eval(*_args, **_kwargs):
    raise RuntimeError('shadow runner exploded')


@pytest.mark.asyncio
class TestRow14RunnerFailureIsContained:
    async def test_production_returns_while_its_cell_still_runs(self, live):
        base = live.base_config(shadow_config(CANDIDATES[0]))
        baseline = await live.baseline(base)
        wired = live.wire(base)
        live.agents.hold()

        workflow, terminal = await wired.run()
        await live.agents.until_held(1)
        [running] = wired.cells()
        live.agents.release()
        await wired.coordinator.join()

        assert report_of(workflow, terminal) == baseline
        assert running.state is ShadowCellState.RUNNING
        [cell] = wired.cells()
        assert cell.state is ShadowCellState.AWAITING_REFERENCE

    async def test_a_raising_runner_fails_its_cell_and_production_is_unchanged(self, live, monkeypatch):
        monkeypatch.setattr('orchestrator.evals.shadow_runner.run_shadow_eval', _failing_eval)
        base = live.base_config(shadow_config(CANDIDATES[0]))
        baseline = await live.baseline(base)
        wired = live.wire(base)

        workflow, terminal = await wired.run()
        await wired.coordinator.join()

        assert report_of(workflow, terminal) == baseline
        [cell] = wired.cells()
        assert cell.state is ShadowCellState.FAILED
        assert cell.reason == 'runner_raised:RuntimeError'
        ended = wired.events_of(EventType.shadow_cell_ended)
        assert [(event['data']['state'], event['data']['reason']) for event in ended] == [
            ('failed', 'runner_raised:RuntimeError'),
        ]
        assert wired.cells(states=HELD_STATES) == []


@pytest.mark.asyncio
class TestRow4ALandingSettlesTheCell:
    async def test_the_merge_lanes_landing_settles_the_awaiting_cell(self, live, tmp_path):
        base = live.base_config(shadow_config(CANDIDATES[0]))
        baseline = await live.baseline(base)
        wired = live.wire(base)
        workflow, terminal = await wired.run()
        await wired.coordinator.join()
        [awaiting] = wired.cells()
        intake = build_intake(tmp_path, RecordingLifecycle(), finalized_sink=wired.coordinator)
        request = fresh_request(wired.production.worktree, TASK_ID)

        intake.buffer_owned_request(request)
        request.result.set_result(MergeOutcome('done', merge_sha=LANDED_SHA))
        await settled()
        await wired.coordinator.join()

        assert report_of(workflow, terminal) == baseline
        assert awaiting.state is ShadowCellState.AWAITING_REFERENCE
        [cell] = wired.cells()
        assert cell.state is ShadowCellState.SETTLED
        assert cell.reference_kind is ReferenceKind.LANDED
        assert cell.reference_sha == LANDED_SHA
        assert cell.result_path is not None
        assert cell.result_path.is_file()
        settled_events = wired.events_of(EventType.shadow_cell_settled)
        assert [event['data']['reference_sha'] for event in settled_events] == [LANDED_SHA]


@pytest.mark.asyncio
class TestRow7CapsWaitLikeProduction:
    async def test_a_capped_session_resumes_on_the_next_account_and_the_cell_completes(self, live):
        live.usage_gate = two_account_gate()
        live.agents.shadow_script = cap_first_shadow_session()
        base = live.base_config(shadow_config(CANDIDATES[0]))
        baseline = await live.baseline(base)
        wired = live.wire(base)

        workflow, terminal = await wired.run()
        await wired.coordinator.join()

        assert report_of(workflow, terminal) == baseline
        assert live.production_unchanged(wired)
        capped, resumed = live.agents.shadow_calls()
        assert (capped.oauth_token, resumed.oauth_token) == POOL_TOKENS
        assert capped.session_id is not None
        assert resumed.resume_session_id == capped.session_id
        [cell] = wired.cells()
        assert cell.state is ShadowCellState.AWAITING_REFERENCE

    async def test_a_codex_candidate_dispatches_on_a_frozen_pool_and_the_cell_completes(
        self, live, tmp_path, monkeypatch,
    ):
        """The codex implementer takes no Claude slot, so it dispatches while the pool is frozen.

        The cell's Claude-backed judge does wait, like production's. Its park
        ends when the gate's own resume probe confirms an account, and the
        probe confirms only once the codex dispatch has been observed, never
        at a reset time; then the cell completes. The ChatGPT login the codex
        arm needs is a tmp one, so the row never reads the host's ~/.codex.
        """
        write_chatgpt_login(tmp_path / 'codex-home')
        monkeypatch.setenv('CODEX_HOME', str(tmp_path / 'codex-home'))
        thaw = asyncio.Event()
        gate = live.usage_gate = two_account_gate(
            wait_for_reset=True, probe=probe_blocked_until(thaw),
            probe_interval_secs=0, max_probe_interval_secs=0,
        )
        frozen_at_dispatch: list[bool] = []
        observe = observe_shadow_sessions(lambda: pool_frozen(gate), frozen_at_dispatch, then=thaw.set)
        shadow_kwargs: list[Mapping[str, Any]] = []

        def recording(call: ImplementerCall, kwargs: Mapping[str, Any]) -> AgentResult | None:
            shadow_kwargs.append(dict(kwargs))
            return observe(call, kwargs)

        live.agents.shadow_script = recording
        base = live.base_config(shadow_config(CODEX_CANDIDATE))
        baseline = await live.baseline(base)
        wired = live.wire(base)
        try:
            await freeze_pool(gate, reset_in=POOL_RESET_IN)

            workflow, terminal = await wired.run()
            await wired.coordinator.join()
        finally:
            thaw.set()

        assert report_of(workflow, terminal) == baseline
        assert live.production_unchanged(wired)
        [call] = live.agents.shadow_calls()
        assert (call.backend, call.oauth_token) == ('codex', None)
        assert [kwargs['codex_auth'] for kwargs in shadow_kwargs] == [CodexAuth.CHATGPT_LOGIN]
        assert frozen_at_dispatch == [True]
        shadow_roles = [
            invocation.role for invocation in live.agents.invocations
            if is_under(invocation.cwd, eval_root_of(wired.production))
        ]
        assert shadow_roles.index('judge') > shadow_roles.index('implementer')
        [cell] = wired.cells()
        assert cell.state is ShadowCellState.AWAITING_REFERENCE

    async def test_spent_cap_patience_excludes_the_cell_as_usage_cap(self, live):
        live.usage_gate = two_account_gate()
        live.agents.shadow_script = every_shadow_session(
            AllAccountsCappedException(2, DEFAULT_CAP_WAIT_SANITY_SECS, 'shadow implementer'),
        )
        base = live.base_config(shadow_config(CANDIDATES[0]))
        baseline = await live.baseline(base)
        wired = live.wire(base)

        workflow, terminal = await wired.run()
        await wired.coordinator.join()

        assert report_of(workflow, terminal) == baseline
        assert live.production_unchanged(wired)
        [cell] = wired.cells()
        assert (cell.state, cell.reason) == (
            ShadowCellState.CAP_EXCLUDED, CellEndReason.USAGE_CAP.value,
        )

    async def test_an_endpoint_429_excludes_the_cell_as_provider_limit_in_no_streak(
        self, live, monkeypatch,
    ):
        for token_env in ENDPOINT_CANDIDATES.values():
            monkeypatch.setenv(token_env, 'provider-key')
        live.usage_gate = two_account_gate()
        live.agents.shadow_script = every_shadow_session(PROVIDER_429)
        base = live.base_config(shadow_config(
            *ENDPOINT_CANDIDATES, failure_streak_pause=len(ENDPOINT_CANDIDATES),
        ))
        baseline = await live.baseline(base)
        wired = live.wire(base)

        workflow, terminal = await wired.run()
        await wired.coordinator.join()

        assert report_of(workflow, terminal) == baseline
        assert live.production_unchanged(wired)
        cells = wired.cells()
        assert sorted(cell.candidate for cell in cells) == sorted(ENDPOINT_CANDIDATES)
        assert {(cell.state, cell.reason) for cell in cells} == {
            (ShadowCellState.CAP_EXCLUDED, CellEndReason.PROVIDER_LIMIT.value),
        }
        assert wired.coordinator.storm_state().paused is False


MIMO_CANDIDATES = ('mimo-v2.6-pro-endpoint', 'mimo-v2.6-flash-endpoint')
MIMO_UNCAPTURED_403 = AgentResult(
    success=False,
    output='API Error: 403 {"error":{"message":"uncaptured"}}',
    api_error_status=403,
    cost_usd=0.0,
    turns=0,
    duration_ms=800,
)
IMPLEMENTER_PRO_CREDITS = 552_500
DEBUGGER_PRO_CREDITS = 62_500
CREDIT_TOKENS = {
    'implementer': TokenUsage(input_tokens=1_000, cache_create_tokens=200, cache_read_tokens=5_000, output_tokens=300),
    'debugger': TokenUsage(input_tokens=100, cache_create_tokens=0, cache_read_tokens=1_000, output_tokens=50),
    'reviewer_comprehensive': TokenUsage(input_tokens=1_000_000, output_tokens=1_000_000),
    'judge': TokenUsage(input_tokens=1_000_000, output_tokens=1_000_000),
}


@pytest.fixture
def mimo_plan(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv(MIMO_BASE_URL_ENV, 'https://token-plan-ams.xiaomimimo.com/anthropic')
    monkeypatch.setenv(MIMO_AUTH_TOKEN_ENV, 'tp-rig')


@pytest.mark.asyncio
@pytest.mark.usefixtures('mimo_plan')
class TestSubscriptionCreditArms:
    """A MiMo Token Plan cell is charged its candidate's own credits, and a refused plan brakes (task 7994)."""

    async def test_a_mimo_cell_is_charged_its_implementer_and_debugger_credits(self, live):
        live.usage_gate = two_account_gate()
        live.agents.tokens_by_role = dict(CREDIT_TOKENS)
        base = live.base_config(shadow_config('mimo-v2.6-pro-endpoint'))
        baseline = await live.baseline(base)
        wired = live.wire(base)

        workflow, terminal = await wired.run()
        await wired.coordinator.join()

        assert report_of(workflow, terminal) == baseline
        [cell] = wired.cells()
        assert cell.state is ShadowCellState.AWAITING_REFERENCE
        shadow = live.agents.shadow_invocations
        assert shadow('reviewer_comprehensive') >= 1
        assert shadow('judge') >= 1
        assert cell.cost_credits == (
            shadow('implementer') * IMPLEMENTER_PRO_CREDITS + shadow('debugger') * DEBUGGER_PRO_CREDITS
        )

    async def test_an_uncaptured_refusal_settles_every_mimo_cell_credits_exhausted(self, live):
        live.usage_gate = two_account_gate()
        live.agents.shadow_script = every_shadow_session(MIMO_UNCAPTURED_403)
        base = live.base_config(shadow_config(*MIMO_CANDIDATES, failure_streak_pause=len(MIMO_CANDIDATES)))
        baseline = await live.baseline(base)
        wired = live.wire(base)

        workflow, terminal = await wired.run()
        await wired.coordinator.join()

        assert report_of(workflow, terminal) == baseline
        assert live.production_unchanged(wired)
        cells = wired.cells()
        assert sorted(cell.candidate for cell in cells) == sorted(MIMO_CANDIDATES)
        assert {(cell.state, cell.reason) for cell in cells} == {
            (ShadowCellState.CAP_EXCLUDED, CellEndReason.CREDITS_EXHAUSTED.value),
        }
        assert wired.coordinator.storm_state().paused is False


@pytest.mark.asyncio
class TestRow15OneStepCandidate:
    async def test_a_one_step_candidate_completes_one_step_per_session(self, live_three_steps):
        live = live_three_steps
        base = live.base_config(shadow_config(ONE_STEP_CANDIDATE))
        baseline = await live.baseline(base)
        wired = live.wire(base)

        workflow, terminal = await wired.run()
        await wired.coordinator.join()

        assert report_of(workflow, terminal) == baseline
        assert live.production_unchanged(wired)
        [cell] = wired.cells()
        assert cell.state is ShadowCellState.AWAITING_REFERENCE
        cell_config = build_shadow_orch_config(
            named_eval_config(ONE_STEP_CANDIDATE),
            {'id': fixture_id_of(cell), 'project_root': str(wired.production.repo)},
            base_config=wired.production.config,
        )
        assert cell_config.implementer_brief_variant is ImplementerBriefVariant.ONE_STEP
        prompts = [call.prompt for call in live.agents.shadow_calls()]
        assert len(prompts) == 3
        assert all(ONE_STEP_ACTION in prompt and WHOLE_PLAN_ACTION not in prompt for prompt in prompts)
        assert cell.result_path is not None
        assert json.loads(cell.result_path.read_text())['metrics']['iterations'] == 3
        [log] = live.released_logs.values()
        sessions = [entry.steps_completed for entry in log if isinstance(entry, ImplementerIteration)]
        assert sessions == [('step-1',), ('step-2',), ('step-3',)]
