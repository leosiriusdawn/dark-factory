"""The architect shadow runner: consequence leg 1, a live candidate architect at production's base (task 5390).

The runner is driven through its public prepare/run/release seam over a real
seeded repo; only the architect agent and the plan judge are doubles.
"""

from __future__ import annotations

import copy
import subprocess
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest
from _briefing_helpers import MEMORY_TRANSPORT
from _codex_login_fixture import CountingLoginProbe
from _eval_refusal import codex_launch_failure
from _git_fixtures import seed_repo
from _steward_shadow_doubles import l0_of_cell
from _workflow_helpers import PLAN
from shared.cli_invoke import AllAccountsCappedException
from shared.cli_result import AgentResult, CliSubtype
from shared.eval_lane import SHADOW_FIXTURE_ID_RE
from shared.testing import make_gate_mock
from shared.usage_gate import UsageGate

from orchestrator.agents.codex_login import CodexAuth
from orchestrator.agents.token_pricing import TokenUsage
from orchestrator.artifacts import TaskArtifacts
from orchestrator.config import OrchestratorConfig, load_config
from orchestrator.evals import runner
from orchestrator.evals.architect_eval import open_eval_artifacts
from orchestrator.evals.configs import (
    EvalConfig,
    IncumbentImplementerUnresolved,
    get_config_by_name,
)
from orchestrator.evals.credits import credits_for_usage
from orchestrator.evals.judge import PlanQualityVerdict
from orchestrator.evals.measurement import Scored, UnmeasuredCause
from orchestrator.evals.metrics import RoleUnderTest
from orchestrator.evals.results import ResultStore
from orchestrator.evals.shadow_architect_runner import (
    ArchitectNotMeasured,
    ArchitectShadowRunner,
)
from orchestrator.evals.shadow_cell import ShapeNotWired
from orchestrator.evals.snapshots import eval_worktree_root
from orchestrator.run_store import ShadowCell
from orchestrator.shadow_open_policy import cost_basis_of
from orchestrator.shadow_run_contract import CellRequest, RunEnd
from orchestrator.shadow_scoring import consequence_leg_warranted
from orchestrator.shadow_types import CostBasis, ShadowCellState, ShadowShape, ShadowSubject

pytestmark = pytest.mark.medium

_ARCHITECT_TURNS = 180
_SERVED_MODEL = 'claude-opus-4-7-20261101'
_GATES = {'test': 'true', 'lint': 'true', 'typecheck': 'true'}
_TASK = {'id': '4242', 'title': PLAN['title'], 'description': PLAN['analysis'], 'metadata': {}}
_OPENED_AT = datetime(2026, 12, 8, tzinfo=UTC)


def _candidate() -> EvalConfig:
    config = get_config_by_name('architect-opus-max')
    assert config is not None
    return config


def _codex_architect() -> EvalConfig:
    config = get_config_by_name('architect-codex-gpt6.3-astra')
    assert config is not None
    assert config.backend == 'codex'
    assert config.role is RoleUnderTest.ARCHITECT
    return config


def _git(repo: Path, *args: str, check: bool = True) -> subprocess.CompletedProcess[str]:
    return subprocess.run(['git', *args], cwd=repo, check=check, capture_output=True, text=True)


def _cell(
    base_sha: str, shape: ShadowShape, candidate: EvalConfig, cost_basis: CostBasis,
) -> ShadowCell:
    return ShadowCell(
        cell_id=uuid4().hex,
        project_id='dark_factory',
        task_id='4242',
        shape=shape,
        candidate=candidate.name,
        incumbent='incumbent',
        stratum=('df', 'small', 'feature'),
        base_sha=base_sha,
        state=ShadowCellState.OPENED,
        cost_basis=cost_basis,
        configured_model=candidate.model,
        opened_at=_OPENED_AT,
        settle_deadline=_OPENED_AT + timedelta(hours=48),
        escalation_id='esc-4242-1' if shape.subject is ShadowSubject.L0 else None,
    )


class _Architect:
    """The candidate architect: records each invocation, then plans, declines, refuses or raises."""

    def __init__(
        self, *, plan: dict | None = None, decline: bool = False,
        answer: AgentResult | None = None, raises: BaseException | None = None,
        model_id: str | None = _SERVED_MODEL,
    ) -> None:
        self._plan = plan
        self._decline = decline
        self._answer = answer
        self._raises = raises
        self._model_id = model_id
        self.calls: list[dict[str, Any]] = []
        self.written_plan: dict | None = None

    async def __call__(self, **kwargs: Any) -> AgentResult:
        self.calls.append(kwargs)
        if self._raises is not None:
            raise self._raises
        artifacts = open_eval_artifacts(Path(kwargs['cwd']))
        if self._plan is not None:
            artifacts.write_plan(copy.deepcopy(self._plan))
            self.written_plan = artifacts.read_plan()
        if self._decline:
            artifacts.write_already_done('a' * 40, 'the work already landed')
        if self._answer is not None:
            return self._answer
        return AgentResult(
            success=True, output='done', cost_usd=1.5, duration_ms=2000, turns=12,
            input_tokens=1000, output_tokens=500, model_id=self._model_id,
        )


def _planned() -> dict:
    return copy.deepcopy({**PLAN, 'task_id': '4242'})


class _Rig:
    def __init__(self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
        self.repo = seed_repo(tmp_path / 'repo')
        self.base_sha = _git(self.repo, 'rev-parse', 'HEAD').stdout.strip()
        config_path = tmp_path / 'orch.yaml'
        config_path.write_text(
            f'project_root: {self.repo}\n'
            'test_command: "true"\nlint_command: "true"\ntype_check_command: "true"\n'
            f'max_turns:\n  architect: {_ARCHITECT_TURNS}\n'
        )
        monkeypatch.setenv('ORCH_CONFIG_PATH', str(config_path))
        monkeypatch.setenv('ORCH_PROJECT_ROOT', str(self.repo))
        monkeypatch.setattr(
            MEMORY_TRANSPORT, AsyncMock(side_effect=ConnectionRefusedError(111, 'Connection refused')),
        )
        self.base: OrchestratorConfig = load_config(config_path)
        self.results = ResultStore(tmp_path / 'results')
        self.judge = AsyncMock(return_value=Scored(
            PlanQualityVerdict(plan_quality=0.8, per_criterion={}, reasoning='fine'), cost_usd=0.25,
        ))

    def runner(
        self, architect: _Architect, *, clock: Callable[[], datetime] | None = None,
        chatgpt_login: Callable[[], bool] | None = None, usage_gate: UsageGate | None = None,
    ) -> ArchitectShadowRunner:
        return ArchitectShadowRunner(
            self.base,
            usage_gate=usage_gate,
            results=self.results,
            verify_commands=lambda _project: dict(_GATES),
            invoke=architect,
            judge=self.judge,
            clock=clock,
            chatgpt_login=chatgpt_login,
        )

    def request(
        self, shape: ShadowShape = ShadowShape.ARCHITECT, *,
        candidate: EvalConfig | None = None, cost_basis: CostBasis = CostBasis.METERED,
    ) -> CellRequest:
        candidate = candidate or _candidate()
        cell = _cell(self.base_sha, shape, candidate, cost_basis)
        return CellRequest(
            cell=cell, task=dict(_TASK), candidate=candidate, steward=l0_of_cell(cell, worktree=self.repo),
        )

    def worktrees(self) -> str:
        return _git(self.repo, 'worktree', 'list', '--porcelain').stdout


@pytest.fixture
def rig(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> _Rig:
    return _Rig(tmp_path, monkeypatch)


def _fixture_of(worktree: Path) -> Path:
    return worktree.parent / 'fixture.json'


@pytest.mark.asyncio
async def test_prepare_cuts_a_detached_worktree_with_an_architect_fixture_at_productions_turns(rig: _Rig) -> None:
    request = rig.request()

    worktree = await rig.runner(_Architect(plan=_planned())).prepare(request)

    assert _git(worktree, 'rev-parse', 'HEAD').stdout.strip() == rig.base_sha
    assert _git(worktree, 'symbolic-ref', '-q', 'HEAD', check=False).returncode != 0
    fixture = runner.load_task(_fixture_of(worktree))
    assert SHADOW_FIXTURE_ID_RE.fullmatch(fixture['id'])
    assert fixture.get('plan') is None
    assert fixture['max_architect_turns'] == rig.base.max_turns.architect == _ARCHITECT_TURNS


@pytest.mark.asyncio
async def test_run_asks_the_architect_once_in_the_prepared_worktree_and_carries_its_plan(rig: _Rig) -> None:
    architect = _Architect(plan=_planned())
    shadow = rig.runner(architect)
    request = rig.request()
    worktree = await shadow.prepare(request)

    outcome = await shadow.run(request, worktree)

    assert len(architect.calls) == 1
    assert Path(architect.calls[0]['cwd']) == worktree
    assert architect.calls[0]['max_turns'] == _ARCHITECT_TURNS
    assert outcome.end is RunEnd.COMPLETED
    assert outcome.metrics is not None
    assert outcome.metrics.terminal_kind == 'planned'
    assert outcome.result_path is not None and outcome.result_path.is_file()
    assert outcome.result_path in rig.results.cell_paths()
    assert outcome.plan == architect.written_plan
    assert outcome.cost_usd == outcome.metrics.cost_usd
    assert outcome.served_model == _SERVED_MODEL
    assert consequence_leg_warranted(outcome.metrics)
    assert worktree.is_dir()


@pytest.mark.asyncio
async def test_the_runners_gate_is_the_plan_judges_gate(rig: _Rig) -> None:
    """The architect and the plan judge ride the runner's one borrowed gate (task 14765)."""
    gate = make_gate_mock()
    architect = _Architect(plan=_planned())
    shadow = rig.runner(architect, usage_gate=gate)
    request = rig.request()
    worktree = await shadow.prepare(request)

    await shadow.run(request, worktree)

    rig.judge.assert_awaited_once()
    assert rig.judge.call_args.kwargs['usage_gate'] is gate
    assert [call['oauth_token'] for call in architect.calls] == ['tok']
    gate.shutdown.assert_not_awaited()


@pytest.mark.asyncio
async def test_an_architect_reporting_no_model_leaves_the_served_model_unobserved(rig: _Rig) -> None:
    shadow = rig.runner(_Architect(plan=_planned(), model_id=None))
    request = rig.request()
    worktree = await shadow.prepare(request)

    outcome = await shadow.run(request, worktree)

    assert outcome.served_model is None


@pytest.mark.asyncio
async def test_a_subscription_architect_is_charged_the_credits_of_its_own_tokens(rig: _Rig) -> None:
    mimo = EvalConfig('mimo-architect', 'claude', 'mimo-v2.6-pro', 'high', role=RoleUnderTest.ARCHITECT)
    started, ended = _OPENED_AT, _OPENED_AT + timedelta(minutes=7)
    shadow = rig.runner(_Architect(plan=_planned()), clock=iter((started, ended)).__next__)
    request = rig.request(candidate=mimo, cost_basis=CostBasis.SUBSCRIPTION)
    worktree = await shadow.prepare(request)

    outcome = await shadow.run(request, worktree)

    expected = credits_for_usage(
        'mimo-v2.6-pro', TokenUsage(input_tokens=1000, output_tokens=500), started_at=started, ended_at=ended,
    )
    assert expected.credits > 0
    assert outcome.cost_credits == expected.credits


@pytest.mark.asyncio
async def test_a_declining_architect_completes_with_its_decline_and_no_plan(rig: _Rig) -> None:
    shadow = rig.runner(_Architect(decline=True))
    request = rig.request()
    worktree = await shadow.prepare(request)

    outcome = await shadow.run(request, worktree)

    assert outcome.end is RunEnd.COMPLETED
    assert outcome.metrics is not None
    assert outcome.metrics.terminal_kind == 'already_done'
    assert not outcome.plan
    assert not consequence_leg_warranted(outcome.metrics)


@pytest.mark.asyncio
async def test_an_exhausted_pool_ends_the_run_on_the_usage_cap(rig: _Rig) -> None:
    capped = AllAccountsCappedException(3, 12.0, 'Architect eval probe')
    shadow = rig.runner(_Architect(raises=capped))
    request = rig.request()
    worktree = await shadow.prepare(request)

    outcome = await shadow.run(request, worktree)

    assert outcome.end is RunEnd.USAGE_CAP


@pytest.mark.asyncio
async def test_a_never_asked_architect_is_not_scored_as_the_candidate(rig: _Rig) -> None:
    not_found = AgentResult(
        success=False, subtype='error', api_error_status=404,
        output='model_not_found: The model `opus` does not exist', cost_usd=0.0,
        duration_ms=100, turns=0,
    )
    shadow = rig.runner(_Architect(answer=not_found))
    request = rig.request()
    worktree = await shadow.prepare(request)

    with pytest.raises(ArchitectNotMeasured, match='model_not_found'):
        await shadow.run(request, worktree)


@pytest.mark.asyncio
async def test_a_vendor_architect_that_runs_out_its_wall_clock_is_measured_not_refused(
    rig: _Rig,
) -> None:
    """Zero turns and zero cost is what shared/cli_result.py::is_zero_output_timeout reads as a wedge."""
    vendor = get_config_by_name('architect-gemini-4-neon-high-antigravity')
    assert vendor is not None and vendor.backend == 'gemini'
    timed_out = AgentResult(success=False, output='', timed_out=True, turns=0, cost_usd=0.0)
    shadow = rig.runner(_Architect(answer=timed_out))
    request = rig.request(candidate=vendor, cost_basis=CostBasis.SUBSCRIPTION)
    worktree = await shadow.prepare(request)

    outcome = await shadow.run(request, worktree)

    assert outcome.end is RunEnd.COMPLETED


@pytest.mark.asyncio
async def test_a_never_asked_architect_names_the_result_that_holds_its_evidence(rig: _Rig) -> None:
    not_found = AgentResult(
        success=False, subtype='error', api_error_status=404,
        output='model_not_found: The model `opus` does not exist', cost_usd=0.0,
        duration_ms=100, turns=0,
    )
    shadow = rig.runner(_Architect(answer=not_found))
    request = rig.request()
    worktree = await shadow.prepare(request)

    with pytest.raises(ArchitectNotMeasured) as raised:
        await shadow.run(request, worktree)

    assert str(raised.value.result_path) in str(raised.value)
    assert raised.value.result_path.is_file()


def _login_refusal() -> AgentResult:
    """What ``agents/invoke.py::_invoke_codex`` answers, unspawned, when the ChatGPT login is absent."""
    return AgentResult(
        success=False, subtype=CliSubtype.ERROR_CHATGPT_LOGIN_ABSENT,
        output='codex ChatGPT login absent at /tmp/codex-home/auth.json; '
               'an eval codex child runs on no other credential',
        cost_usd=0.0, duration_ms=5, turns=0,
    )


def _codex_request(rig: _Rig) -> CellRequest:
    candidate = _codex_architect()
    return rig.request(candidate=candidate, cost_basis=cost_basis_of(candidate))


@pytest.mark.asyncio
async def test_a_codex_architect_refused_for_want_of_its_login_ends_chatgpt_login_absent(rig: _Rig) -> None:
    architect = _Architect(answer=_login_refusal())
    shadow = rig.runner(architect, chatgpt_login=CountingLoginProbe(present=False))
    request = _codex_request(rig)
    worktree = await shadow.prepare(request)

    outcome = await shadow.run(request, worktree)

    assert outcome.end is RunEnd.CHATGPT_LOGIN_ABSENT
    assert outcome.metrics is not None
    assert not outcome.plan
    assert architect.calls[0]['codex_auth'] is CodexAuth.CHATGPT_LOGIN


@pytest.mark.asyncio
async def test_a_codex_architect_that_fails_with_its_login_present_is_a_scored_failure(rig: _Rig) -> None:
    shadow = rig.runner(_Architect(answer=_login_refusal()), chatgpt_login=CountingLoginProbe(present=True))
    request = _codex_request(rig)
    worktree = await shadow.prepare(request)

    outcome = await shadow.run(request, worktree)

    assert outcome.end is RunEnd.COMPLETED


@pytest.mark.asyncio
async def test_a_codex_architect_whose_child_died_at_init_is_not_scored_as_the_candidate(rig: _Rig) -> None:
    shadow = rig.runner(_Architect(answer=codex_launch_failure()), chatgpt_login=CountingLoginProbe(present=True))
    request = _codex_request(rig)
    worktree = await shadow.prepare(request)

    with pytest.raises(ArchitectNotMeasured, match='launch_failed') as raised:
        await shadow.run(request, worktree)

    assert raised.value.cause is UnmeasuredCause.LAUNCH_FAILED


@pytest.mark.asyncio
async def test_a_failing_claude_architect_never_reads_the_codex_login(rig: _Rig) -> None:
    failed = AgentResult(
        success=False, subtype='error', output='gave up', cost_usd=0.4, duration_ms=900, turns=7,
    )
    probe = CountingLoginProbe(present=False)
    shadow = rig.runner(_Architect(answer=failed), chatgpt_login=probe)
    request = rig.request()
    worktree = await shadow.prepare(request)

    outcome = await shadow.run(request, worktree)

    assert outcome.end is RunEnd.COMPLETED
    assert probe.reads == 0


@pytest.mark.asyncio
async def test_a_codex_architect_that_plans_never_reads_the_login(rig: _Rig) -> None:
    probe = CountingLoginProbe(present=False)
    shadow = rig.runner(_Architect(plan=_planned()), chatgpt_login=probe)
    request = _codex_request(rig)
    worktree = await shadow.prepare(request)

    outcome = await shadow.run(request, worktree)

    assert outcome.end is RunEnd.COMPLETED
    assert probe.reads == 0


@pytest.mark.asyncio
async def test_an_absent_login_explains_a_codex_architect_never_asked_before_the_refusal_does(rig: _Rig) -> None:
    not_found = AgentResult(
        success=False, subtype='error', api_error_status=404,
        output='model_not_found: The model `gpt-6.3-astra` does not exist', cost_usd=0.0,
        duration_ms=100, turns=0,
    )
    shadow = rig.runner(_Architect(answer=not_found), chatgpt_login=CountingLoginProbe(present=False))
    request = _codex_request(rig)
    worktree = await shadow.prepare(request)

    outcome = await shadow.run(request, worktree)

    assert outcome.end is RunEnd.CHATGPT_LOGIN_ABSENT


@pytest.mark.asyncio
async def test_an_exhausted_pool_ends_a_codex_architect_on_the_cap_whatever_its_login(rig: _Rig) -> None:
    capped = AllAccountsCappedException(3, 12.0, 'Architect eval probe')
    shadow = rig.runner(_Architect(raises=capped), chatgpt_login=CountingLoginProbe(present=False))
    request = _codex_request(rig)
    worktree = await shadow.prepare(request)

    outcome = await shadow.run(request, worktree)

    assert outcome.end is RunEnd.USAGE_CAP


@pytest.mark.asyncio
@pytest.mark.parametrize(
    'shape', [s for s in ShadowShape if s is not ShadowShape.ARCHITECT], ids=lambda s: s.value,
)
async def test_a_cell_of_another_shape_is_refused_before_any_worktree(rig: _Rig, shape: ShadowShape) -> None:
    with pytest.raises(ShapeNotWired):
        await rig.runner(_Architect()).prepare(rig.request(shape))

    assert not eval_worktree_root(rig.repo).exists() or not any(eval_worktree_root(rig.repo).iterdir())
    assert rig.worktrees().count('worktree ') == 1


def _with_shadow_eval(base: OrchestratorConfig, **update: Any) -> OrchestratorConfig:
    return base.model_copy(update={'shadow_eval': base.shadow_eval.model_copy(update=update)})


@pytest.mark.asyncio
async def test_an_unresolvable_incumbent_refuses_leg_one_before_any_worktree(rig: _Rig) -> None:
    rig.base = _with_shadow_eval(
        rig.base, shapes=[ShadowShape.ARCHITECT_CONSEQUENCE], consequence_implementer='no-such-config',
    )

    with pytest.raises(IncumbentImplementerUnresolved, match='no-such-config'):
        await rig.runner(_Architect(plan=_planned())).prepare(rig.request())

    assert rig.worktrees().count('worktree ') == 1


@pytest.mark.asyncio
async def test_without_leg_two_an_architect_cell_does_not_need_the_incumbent(rig: _Rig) -> None:
    rig.base = _with_shadow_eval(
        rig.base, shapes=[ShadowShape.ARCHITECT], consequence_implementer='no-such-config',
    )

    worktree = await rig.runner(_Architect(plan=_planned())).prepare(rig.request())

    assert worktree.exists()


@pytest.mark.asyncio
async def test_release_removes_the_worktree_its_meta_root_and_the_fixture(rig: _Rig) -> None:
    shadow = rig.runner(_Architect(plan=_planned()))
    request = rig.request()
    worktree = await shadow.prepare(request)
    await shadow.run(request, worktree)
    meta_root = TaskArtifacts.meta_root_for(worktree.parent, worktree.name)
    assert meta_root.exists()

    await shadow.release(request, worktree)

    assert not worktree.exists()
    assert not meta_root.exists()
    assert not _fixture_of(worktree).exists()
    assert str(worktree) not in rig.worktrees()
