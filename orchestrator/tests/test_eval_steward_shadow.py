"""One shadow steward L0 run (task 5820): ``evals/steward_shadow.py::run_steward_l0``.

The run is driven for real down to ``invoke_with_cap_retry``; only the agent
subprocess (``invoke_fn``), verify, the HEAD read and the briefing builders
are faked.
"""

from __future__ import annotations

import dataclasses
import json
import subprocess
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock

import pytest
from _steward_shadow_doubles import (
    BASE_SHA,
    BriefingFactory,
    FakeStewardAgent,
    agent_result,
    escalation_record,
    fake_linked_worktree,
    recorder_paths_of,
    session_mode_refusal,
    steward_cell,
    steward_l0,
)
from _verify_result_doubles import real_verify_result
from shared.cli_invoke import AllAccountsCappedException
from shared.cli_result import CliSubtype
from shared.eval_lane import SHADOW_FIXTURE_ID_RE
from shared.testing import make_gate_mock
from shared.testing_resume_rejection import measured_resume_rejection

from orchestrator.agents.codex_login import CodexAuth
from orchestrator.agents.steward_digest import HandledL0
from orchestrator.config import OrchestratorConfig, SandboxConfig
from orchestrator.evals.configs import EvalConfig
from orchestrator.evals.live_fixture import build_live_fixture, live_verify_commands
from orchestrator.evals.metrics import RoleUnderTest
from orchestrator.evals.shadow_invocation import build_shadow_orch_config
from orchestrator.evals.snapshots import read_worktree_head, reseed_eval_worktree
from orchestrator.evals.steward_shadow import (
    StewardL0Outcome,
    StewardL0Run,
    run_steward_l0,
    steward_shadow_invocation,
)
from orchestrator.fm_retry import FM_NULL_SENTINEL_URL
from orchestrator.mcp.escalation_recorder import RecorderNeverServed, read_recorded_calls
from orchestrator.shadow_run_contract import RunEnd
from orchestrator.shadow_steward import RecordedCall, load_steward_result, steward_arm_config
from orchestrator.shadow_types import StewardAction
from orchestrator.steward_session_mode import StewardSessionMode
from orchestrator.workflow_types import StewardReescalatedL1, StewardResolved

pytestmark = pytest.mark.asyncio

_NEW_HEAD = 'b' * 40
_ROUTED_TURNS = 7


def _base(tmp_path: Path) -> OrchestratorConfig:
    return OrchestratorConfig(
        project_root=tmp_path, sandbox=SandboxConfig(enabled=True, backend='landlock'),
    )


def _worktree(tmp_path: Path) -> Path:
    return fake_linked_worktree(tmp_path / 'eval-worktrees' / f'shadow_4242_{"f" * 32}')


class _Verify:
    def __init__(self, passed: bool = True) -> None:
        self.passed = passed
        self.calls: list[dict[str, Any]] = []

    async def __call__(
        self, worktree: Path, config: OrchestratorConfig, module_configs: list, task_files=None,
        **kwargs: Any,
    ):
        self.calls.append({
            'worktree': worktree, 'config': config, 'module_configs': module_configs, **kwargs,
        })
        return real_verify_result(self.passed)


class _Head:
    def __init__(self, sha: str | None) -> None:
        self.sha = sha
        self.read: list[Path] = []

    async def __call__(self, worktree: Path) -> str | None:
        self.read.append(worktree)
        return self.sha


class _Rig:
    def __init__(self, tmp_path: Path, *, agent: FakeStewardAgent | None = None,
                 head: str | None = BASE_SHA, verify_passed: bool = True) -> None:
        self.tmp_path = tmp_path
        self.base = _base(tmp_path)
        self.worktree = _worktree(tmp_path)
        self.results_dir = tmp_path / 'results'
        self.agent = agent or FakeStewardAgent()
        self.verify = _Verify(verify_passed)
        self.head = _Head(head)
        self.briefings = BriefingFactory()
        self.usage_gate: Any = None

    def request(
        self,
        *,
        arm: StewardSessionMode = 'resume',
        cell_id: str = '01JSTEWARDAAAAAAAAAAAAAAAA',
        escalation_id: str = 'esc-4242-1',
        carried_session_id: str | None = None,
        carried_total_usd: float | None = None,
        handled: tuple[HandledL0, ...] = (),
        pending: tuple[dict[str, Any], ...] | None = None,
    ) -> StewardL0Run:
        other: StewardSessionMode = 'fresh_per_l0' if arm == 'resume' else 'resume'
        return StewardL0Run(
            cell=steward_cell(
                cell_id=cell_id, escalation_id=escalation_id, candidate=arm, incumbent=other,
            ),
            l0=steward_l0(
                escalation_id, worktree=self.tmp_path / 'prod', production_mode=other,
                pending=pending,
            ),
            candidate=steward_arm_config(arm, model='opus', effort='high', max_turns=_ROUTED_TURNS),
            worktree=self.worktree,
            carried_session_id=carried_session_id,
            carried_total_usd=carried_total_usd,
            handled=handled,
        )

    async def run(self, request: StewardL0Run) -> StewardL0Outcome:
        return await run_steward_l0(
            request,
            base_config=self.base,
            usage_gate=self.usage_gate,
            results_dir=self.results_dir,
            invoke_fn=self.agent,
            verify=self.verify,
            read_head=self.head,
            briefing_factory=self.briefings,
        )

    def fixture(self, request: StewardL0Run) -> dict:
        return build_live_fixture(
            dict(request.l0.task),
            base_sha=request.cell.base_sha,
            project_root=self.base.project_root,
            plan=None,
            verify_commands=live_verify_commands(request.cell.project_id),
            shape='steward',
            cell_id=request.cell.cell_id,
        )

    def shadow_config(self, request: StewardL0Run) -> OrchestratorConfig:
        return build_shadow_orch_config(request.candidate, self.fixture(request), self.base)


def _productions_pending() -> tuple[dict[str, Any], ...]:
    return (escalation_record('esc-4242-2'), escalation_record('esc-4242-1'))


def _handled(escalation_id: str = 'esc-4242-0') -> HandledL0:
    return HandledL0(
        escalation_id=escalation_id, category='design_concern',
        outcome=StewardResolved(resolution_text='earlier ruling'),
    )


class TestInvocation:
    async def test_the_agent_receives_the_shadow_steward_invocation(self, tmp_path: Path):
        rig = _Rig(tmp_path)
        request = rig.request(arm='resume')
        await rig.run(request)

        [kwargs] = rig.agent.invocations
        config = rig.shadow_config(request)
        assert request.candidate.max_turns is not None
        expected = steward_shadow_invocation(
            config,
            prompt=kwargs['prompt'],
            model='opus',
            effort='high',
            max_turns=request.candidate.max_turns,
            max_budget_usd=rig.base.budgets.steward,
            worktree=rig.worktree,
            cell_id=request.cell.cell_id,
            resume_session_id=None,
            resume_prior_total_cost_usd=None,
        )
        assert {key: kwargs.get(key) for key in expected} == expected
        assert kwargs['cwd'] == rig.worktree
        assert kwargs['max_turns'] == _ROUTED_TURNS != rig.base.max_turns.steward
        assert kwargs['max_budget_usd'] == rig.base.budgets.steward
        assert kwargs['timeout_seconds'] == rig.base.timeouts.steward
        assert 'resume_session_id' not in kwargs

    async def test_the_shadow_steward_dispatches_codex_on_the_chatgpt_login(self, tmp_path: Path):
        rig = _Rig(tmp_path)
        await rig.run(rig.request())

        [kwargs] = rig.agent.invocations
        assert kwargs['codex_auth'] is CodexAuth.CHATGPT_LOGIN

    async def test_a_config_without_the_eval_profile_lets_codex_use_any_credential(self, tmp_path: Path):
        rig = _Rig(tmp_path)

        invocation = steward_shadow_invocation(
            rig.base,
            prompt='p',
            model='opus',
            effort='high',
            max_turns=10,
            max_budget_usd=1.0,
            worktree=rig.worktree,
            cell_id='cell-1',
            resume_session_id=None,
            resume_prior_total_cost_usd=None,
        )

        assert rig.base.codex_auth is CodexAuth.ANY
        assert invocation['codex_auth'] is CodexAuth.ANY

    async def test_the_shadow_config_is_keyed_by_the_cells_fixture_and_null_memory(
        self, tmp_path: Path,
    ):
        rig = _Rig(tmp_path)
        request = rig.request()
        await rig.run(request)

        [briefing] = rig.briefings.made
        fixture_id = rig.fixture(request)['id']
        assert SHADOW_FIXTURE_ID_RE.fullmatch(fixture_id)
        assert request.cell.cell_id in fixture_id
        assert briefing.config == rig.shadow_config(request)
        assert briefing.config.fused_memory.url == FM_NULL_SENTINEL_URL

    async def test_the_recorder_snapshot_holds_the_l0s_escalation(self, tmp_path: Path):
        rig = _Rig(tmp_path)
        request = rig.request()
        await rig.run(request)

        [kwargs] = rig.agent.invocations
        _calls, snapshot = recorder_paths_of(kwargs)
        payload = json.loads(snapshot.read_text())
        assert payload['escalation'] == dict(request.l0.escalation)
        assert payload['escalation']['id'] == 'esc-4242-1'

    @pytest.mark.defect('followup:5820:esc5820-1-s4-pending-list')
    async def test_the_recorder_snapshot_holds_productions_pending_list(self, tmp_path: Path):
        rig = _Rig(tmp_path)
        request = rig.request(pending=_productions_pending())
        await rig.run(request)

        [kwargs] = rig.agent.invocations
        _calls, snapshot = recorder_paths_of(kwargs)
        payload = json.loads(snapshot.read_text())
        assert payload['pending'] == list(_productions_pending())
        assert payload['escalation'] == escalation_record('esc-4242-1')


class TestPromptChoice:
    async def test_the_resume_arm_continues_a_carried_session(self, tmp_path: Path):
        rig = _Rig(tmp_path)
        await rig.run(rig.request(
            arm='resume', carried_session_id='sess-0', carried_total_usd=1.25,
            handled=(_handled(),),
        ))

        [kwargs] = rig.agent.invocations
        [briefing] = rig.briefings.made
        [(builder, _args)] = briefing.built
        assert builder == 'continuation'
        assert kwargs['prompt'] == 'CONTINUE esc-4242-1'
        assert kwargs['resume_session_id'] == 'sess-0'
        assert kwargs['resume_prior_total_cost_usd'] == 1.25

    async def test_the_resume_arm_without_a_session_briefs_fully(self, tmp_path: Path):
        rig = _Rig(tmp_path)
        await rig.run(rig.request(arm='resume', handled=(_handled(),)))

        [kwargs] = rig.agent.invocations
        [(builder, args)] = rig.briefings.made[0].built
        assert builder == 'initial'
        assert args['handled'] == ()
        assert args['worktree'] == rig.worktree
        assert kwargs['prompt'] == 'INITIAL esc-4242-1 handled=0'
        assert 'resume_session_id' not in kwargs
        assert 'resume_prior_total_cost_usd' not in kwargs

    async def test_the_fresh_arm_briefs_with_the_digest_and_never_resumes(self, tmp_path: Path):
        rig = _Rig(tmp_path)
        handled = (_handled(),)
        await rig.run(rig.request(
            arm='fresh_per_l0', carried_session_id='sess-0', carried_total_usd=1.25,
            handled=handled,
        ))

        [kwargs] = rig.agent.invocations
        [(builder, args)] = rig.briefings.made[0].built
        assert builder == 'initial'
        assert args['handled'] == handled
        assert kwargs['prompt'] == 'INITIAL esc-4242-1 handled=1'
        assert 'resume_session_id' not in kwargs

    @pytest.mark.defect('followup:5820:esc5820-1-s4-pending-list')
    @pytest.mark.parametrize('arm', ['resume', 'fresh_per_l0'])
    async def test_an_initial_briefing_lists_productions_pending_escalations(
        self, tmp_path: Path, arm: StewardSessionMode,
    ):
        rig = _Rig(tmp_path)
        await rig.run(rig.request(arm=arm, pending=_productions_pending()))

        [(builder, args)] = rig.briefings.made[0].built
        assert builder == 'initial'
        assert args['pending_escalations'] == list(_productions_pending())


class TestResult:
    async def test_the_result_measures_the_run(self, tmp_path: Path):
        agent = FakeStewardAgent(
            calls=[('resolve_issue', {'escalation_id': 'esc-4242-1', 'action': 'resume',
                                      'resolution': 'ruled: keep going'})],
            default=agent_result(cost_usd=0.5, turns=9, duration_ms=1234, session_id='sess-9',
                                 reported_total_cost_usd=2.0),
        )
        rig = _Rig(tmp_path, agent=agent)
        outcome = await rig.run(rig.request(
            arm='resume', carried_session_id='sess-0', carried_total_usd=1.5,
        ))

        assert outcome.end is RunEnd.COMPLETED
        result = outcome.result
        assert result is not None
        assert (result.cost_usd, result.turns, result.duration_ms) == (0.5, 9, 1234)
        assert result.budget_killed is False
        assert result.fresh_fallbacks == 0
        assert result.resumed_session is True
        assert result.action is StewardAction.RESOLVE
        assert result.calls == (RecordedCall('resolve_issue', {
            'escalation_id': 'esc-4242-1', 'action': 'resume', 'resolution': 'ruled: keep going',
        }),)
        assert result.arm == 'resume'
        assert result.production_mode == 'fresh_per_l0'
        assert result.escalation_id == 'esc-4242-1'
        assert result.served_model == 'claude-opus-4-7'
        assert outcome.result_path is not None
        assert outcome.result_path.is_relative_to(rig.results_dir)
        assert load_steward_result(outcome.result_path) == result
        assert outcome.session_id == 'sess-9'
        assert outcome.reported_total_usd == 2.0
        assert outcome.handled_entry == HandledL0(
            escalation_id='esc-4242-1', category='design_concern',
            outcome=StewardResolved(resolution_text='ruled: keep going'),
        )

    async def test_a_silent_agent_did_nothing(self, tmp_path: Path):
        rig = _Rig(tmp_path)
        outcome = await rig.run(rig.request(arm='fresh_per_l0'))

        assert outcome.result is not None
        assert outcome.result.action is StewardAction.NONE
        assert outcome.result.calls == ()
        assert outcome.result.resumed_session is False
        assert outcome.handled_entry is None

    async def test_an_escalating_agent_hands_the_digest_a_reescalation(self, tmp_path: Path):
        agent = FakeStewardAgent(calls=[('escalate_blocker', {'summary': 'needs a human'})])
        rig = _Rig(tmp_path, agent=agent)
        outcome = await rig.run(rig.request(arm='fresh_per_l0'))

        assert outcome.result is not None
        assert outcome.result.action is StewardAction.ESCALATE
        assert outcome.handled_entry is not None
        assert isinstance(outcome.handled_entry.outcome, StewardReescalatedL1)

    async def test_a_spent_budget_is_budget_killed(self, tmp_path: Path):
        agent = FakeStewardAgent(default=agent_result(
            success=False, subtype=CliSubtype.ERROR_MAX_BUDGET_USD, cost_usd=5.0,
        ))
        rig = _Rig(tmp_path, agent=agent)
        outcome = await rig.run(rig.request(arm='fresh_per_l0'))

        assert outcome.result is not None
        assert outcome.result.budget_killed is True

    async def test_a_rejected_resume_counts_a_fresh_fallback(self, tmp_path: Path):
        agent = FakeStewardAgent(replies=[measured_resume_rejection('sess-0')])
        rig = _Rig(tmp_path, agent=agent)
        rig.usage_gate = make_gate_mock(before_invoke=AsyncMock(return_value='tok'))
        outcome = await rig.run(rig.request(
            arm='resume', carried_session_id='sess-0', carried_total_usd=1.0,
        ))

        assert len(agent.invocations) == 2
        retry = agent.invocations[1]
        assert 'resume_session_id' not in retry
        assert retry['prompt'] == 'INITIAL esc-4242-1 handled=0'
        assert outcome.result is not None
        assert outcome.result.fresh_fallbacks == 1
        assert outcome.result.resumed_session is True

    async def test_two_l0s_in_one_lineage_worktree_record_apart(self, tmp_path: Path):
        agent = FakeStewardAgent(calls=[('escalate_info', {'summary': 'noted'})])
        rig = _Rig(tmp_path, agent=agent)
        first = await rig.run(rig.request(cell_id='01JSTEWARDAAAAAAAAAAAAAAA1', escalation_id='esc-4242-1'))
        agent.calls = [('resolve_issue', {'escalation_id': 'esc-4242-2', 'action': 'dismiss'})]
        second = await rig.run(rig.request(cell_id='01JSTEWARDAAAAAAAAAAAAAAA2', escalation_id='esc-4242-2'))

        first_record, _ = recorder_paths_of(agent.invocations[0])
        second_record, _ = recorder_paths_of(agent.invocations[1])
        assert first_record != second_record
        assert first.result is not None and second.result is not None
        assert [call.tool for call in first.result.calls] == ['escalate_info']
        assert [call.tool for call in second.result.calls] == ['resolve_issue']
        assert read_recorded_calls(second_record) == second.result.calls


class TestCommits:
    async def test_a_moved_head_is_committed_and_verified(self, tmp_path: Path):
        rig = _Rig(tmp_path, head=_NEW_HEAD, verify_passed=False)
        request = rig.request()
        outcome = await rig.run(request)

        assert outcome.result is not None
        assert outcome.result.committed is True
        assert outcome.result.verify_passed is False
        [call] = rig.verify.calls
        gates = live_verify_commands(request.cell.project_id)
        assert call['worktree'] == rig.worktree
        assert (call['config'].test_command, call['config'].lint_command,
                call['config'].type_check_command) == (gates['test'], gates['lint'], gates['typecheck'])
        assert rig.head.read == [rig.worktree]

    async def test_an_unmoved_head_is_not_verified(self, tmp_path: Path):
        rig = _Rig(tmp_path, head=BASE_SHA)
        outcome = await rig.run(rig.request())

        assert outcome.result is not None
        assert outcome.result.committed is False
        assert outcome.result.verify_passed is None
        assert rig.verify.calls == []


class TestRunEnd:
    async def test_an_exhausted_pool_ends_on_the_usage_cap(self, tmp_path: Path):
        agent = FakeStewardAgent(replies=[
            AllAccountsCappedException(retries=3, elapsed_secs=60.0, label='shadow steward'),
        ])
        rig = _Rig(tmp_path, agent=agent)
        outcome = await rig.run(rig.request())

        assert outcome.end is RunEnd.USAGE_CAP
        assert outcome.result is None
        assert outcome.result_path is None
        assert outcome.handled_entry is None

    async def test_a_completed_run_ends_completed(self, tmp_path: Path):
        rig = _Rig(tmp_path)
        outcome = await rig.run(rig.request())
        assert outcome.end is RunEnd.COMPLETED

    async def test_a_cell_whose_recorder_never_served_fails_instead_of_measuring_a_give_up(
        self, tmp_path: Path,
    ):
        rig = _Rig(tmp_path, agent=FakeStewardAgent(recorder_serves=False))
        request = rig.request()

        with pytest.raises(RecorderNeverServed):
            await rig.run(request)

        assert not (rig.results_dir / f'steward-{request.cell.cell_id}.json').exists()
        assert rig.verify.calls == []

    async def test_an_earlier_attempts_served_recorder_does_not_vouch_for_the_last(
        self, tmp_path: Path,
    ):
        agent = FakeStewardAgent(
            replies=[measured_resume_rejection('sess-0')], recorder_serves=[True, False],
        )
        rig = _Rig(tmp_path, agent=agent)
        rig.usage_gate = make_gate_mock(before_invoke=AsyncMock(return_value='tok'))

        with pytest.raises(RecorderNeverServed):
            await rig.run(rig.request(
                arm='resume', carried_session_id='sess-0', carried_total_usd=1.0,
            ))

        assert len(agent.invocations) == 2

    async def test_a_never_served_cell_names_how_the_agent_ended(self, tmp_path: Path):
        agent = FakeStewardAgent(
            default=agent_result(
                success=False, subtype='error_during_execution', stderr='boot\nOAuth token expired\n',
            ),
            recorder_serves=False,
        )
        rig = _Rig(tmp_path, agent=agent)

        with pytest.raises(RecorderNeverServed) as raised:
            await rig.run(rig.request())

        message = str(raised.value)
        assert 'success=False' in message
        assert "subtype='error_during_execution'" in message
        assert "stderr='OAuth token expired'" in message


class TestRefusal:
    async def test_a_candidate_without_a_turn_cap_is_refused_naming_the_cell(self, tmp_path: Path):
        rig = _Rig(tmp_path)
        request = rig.request()
        uncapped = EvalConfig('resume', 'claude', 'opus', 'high', role=RoleUnderTest.STEWARD)

        with pytest.raises(ValueError, match=request.cell.cell_id):
            dataclasses.replace(request, candidate=uncapped)

    async def test_a_cell_naming_no_session_mode_is_refused_before_any_invocation(
        self, tmp_path: Path,
    ):
        rig = _Rig(tmp_path)
        request = rig.request()
        refused = dataclasses.replace(
            request, cell=dataclasses.replace(request.cell, candidate='carry'),
        )

        with pytest.raises(ValueError, match=session_mode_refusal('carry')):
            await rig.run(refused)
        assert rig.agent.invocations == []


@pytest.mark.parametrize('arm', ['resume', 'fresh_per_l0'])
async def test_the_run_carries_its_session_for_the_runner(tmp_path: Path, arm: StewardSessionMode):
    rig = _Rig(tmp_path)
    outcome = await rig.run(rig.request(arm=arm))
    assert outcome.session_id == 'sess-1'
    assert outcome.reported_total_usd == 0.75


def _git(cwd: Path, *args: str) -> str:
    return subprocess.run(
        ['git', *args], cwd=cwd, check=True, capture_output=True, text=True,
    ).stdout.strip()


def _repo_with_two_commits(root: Path) -> tuple[str, str]:
    root.mkdir()
    _git(root, 'init', '-q')
    _git(root, 'config', 'user.email', 't@example.com')
    _git(root, 'config', 'user.name', 't')
    (root / '.gitignore').write_text('.venv/\n')
    (root / 'a.txt').write_text('one\n')
    _git(root, 'add', '-A')
    _git(root, 'commit', '-qm', 'one')
    first = _git(root, 'rev-parse', 'HEAD')
    (root / 'a.txt').write_text('two\n')
    _git(root, 'commit', '-qam', 'two')
    return first, _git(root, 'rev-parse', 'HEAD')


@pytest.mark.medium
class TestWorktreeHelpers:
    async def test_a_reseed_restores_the_commit_and_keeps_ignored_dirs(self, tmp_path: Path):
        repo = tmp_path / 'repo'
        first, second = _repo_with_two_commits(repo)
        (repo / 'a.txt').write_text('dirty\n')
        (repo / 'stray.txt').write_text('untracked\n')
        (repo / '.venv').mkdir()
        (repo / '.venv' / 'keep').write_text('venv\n')

        await reseed_eval_worktree(repo, first)

        assert await read_worktree_head(repo) == first != second
        assert (repo / 'a.txt').read_text() == 'one\n'
        assert not (repo / 'stray.txt').exists()
        assert (repo / '.venv' / 'keep').exists()

    async def test_an_unreadable_head_is_none(self, tmp_path: Path):
        assert await read_worktree_head(tmp_path) is None
