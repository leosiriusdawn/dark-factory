"""Try one agent host with a real review, and keep a receipt if it does what this workstation would.

The review is a small fixed change in a disposable clone of the project, so
nothing of it can land. It takes the way every remote review takes: the
preflight, the lease, the worker, the publication, the cost row, the
settlement and the reap. Only two collaborators of the production dispatch
differ: the host is the one that was named, whether or not its grant is
enabled, and nothing runs here instead.

Contract: ``plans/remote-agent-workers-prd.md`` §2.
"""

from __future__ import annotations

import asyncio
import dataclasses
import json
import os
import tempfile
import uuid
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Final

from shared.account_state import PoolFrozen
from shared.billing_mode import BillingMode
from shared.cli_invoke import AllAccountsCappedException, invoke_with_cap_retry
from shared.cli_result import AgentResult
from shared.config_dir import TaskConfigDir
from shared.cost_store import CostStore
from shared.run_events import EventType
from shared.transcript_archive import durable_archive_path
from shared.usage_gate import UsageGate

from orchestrator.agent_attempt_state import AttemptRecord
from orchestrator.agent_charges import AttemptCharges
from orchestrator.agent_dispatch import AgentDispatch, SessionDispatch
from orchestrator.agent_execution import (
    AgentAttemptSpec,
    AttemptContext,
    AttemptInterrupted,
    AttemptLauncher,
    AttemptRefused,
    AttemptUnresolved,
)
from orchestrator.agent_hosts import AgentHosts, AgentHostsError, AgentHostTarget, load_agent_hosts
from orchestrator.agent_ledger import AgentLedger, LedgerUnavailable
from orchestrator.agent_pool import AgentPool, refusal_on
from orchestrator.agent_portability import AttemptSite
from orchestrator.agent_qualification import RuntimeUnreadable, policy_of, workstation_runtime
from orchestrator.agent_review import ReviewPublisher, workspace_of_task
from orchestrator.agent_transport import AgentTransport
from orchestrator.agent_trial_receipt import TrialReceipt, WorkstationRuntime
from orchestrator.agent_worker_profiles import WorkerProfile, profile_of_role
from orchestrator.agents.review_briefing import ReviewBriefing, render_context_complete_review
from orchestrator.agents.roles import reviewers_for
from orchestrator.artifacts import TaskArtifacts
from orchestrator.config import OrchestratorConfig
from orchestrator.deployed_sha import DeployedSha
from orchestrator.git_run import run_git
from orchestrator.lane_task_dir import archive_root_for
from orchestrator.review_inputs import gather_review_subject
from orchestrator.session_mcp_registration import required_session_servers

__all__ = ['TRIAL_COST_ROLE', 'ReviewTrial', 'TrialRefused', 'TrialReport']

TRIAL_COST_ROLE: Final = 'agent_trial'
"""The role a trial's spending is booked under."""

_GIT_TIMEOUT_SECS: Final = 600.0
_VERDICTS: Final = ('PASS', 'ISSUES_FOUND')

_TITLE: Final = 'Add a helper that keeps a number within bounds'
_DESCRIPTION: Final = (
    'Add bounded(value, low, high), which returns value, or the nearer bound when value lies outside them, '
    'and refuses bounds that are the wrong way round. Cover both with a test.')
_CHANGE: Final[Mapping[str, str]] = {
    'agent_host_trial/bounded.py': '''"""Keep a number within bounds."""


def bounded(value: float, low: float, high: float) -> float:
    """*value*, or the nearer of *low* and *high* when it lies outside them."""
    if low > high:
        raise ValueError(f'low {low} is above high {high}')
    return min(max(value, low), high)
''',
    'agent_host_trial/test_bounded.py': '''import pytest
from bounded import bounded


@pytest.mark.parametrize(('value', 'expected'), [(-1, 0), (3, 3), (11, 10)])
def test_a_value_is_kept_within_its_bounds(value, expected):
    assert bounded(value, 0, 10) == expected


def test_bounds_the_wrong_way_round_are_refused():
    with pytest.raises(ValueError, match='above'):
        bounded(1, 10, 0)
''',
}


class TrialRefused(Exception):
    """The trial could not have succeeded, so the host was not contacted and nothing was spent."""


@dataclass(frozen=True, kw_only=True)
class TrialReport:
    """What one trial showed."""

    host: str
    machine_id: str
    role: str
    profile: str
    qualified: bool
    detail: str
    """Why it did not qualify the host, or what it proved."""
    request_id: str | None = None
    session_id: str | None = None
    account: str | None = None
    verdict: str | None = None
    cost_usd: float | None = None
    """What the attempt named here cost."""
    attempts: int = 0
    """How many attempts there returned a result, the discarded ones included."""
    spent_usd: float = 0.0
    """What those cost together; what an attempt without a result cost is unknown."""
    duration_ms: int | None = None
    transcript: str | None = None

    def to_dict(self) -> dict[str, object]:
        return dataclasses.asdict(self)

    def render(self) -> str:
        facts = {
            'request': self.request_id, 'session': self.session_id, 'account': self.account,
            'verdict': self.verdict, 'cost': None if self.cost_usd is None else f'{self.cost_usd:.2f} USD',
            'spent': f'{self.spent_usd:.2f} USD in {self.attempts} attempt(s)' if self.attempts else None,
            'duration': None if self.duration_ms is None else f'{self.duration_ms / 1000:.0f} s',
            'transcript': self.transcript,
        }
        outcome = 'QUALIFIED' if self.qualified else 'NOT QUALIFIED'
        return '\n'.join([
            f'{outcome}: {self.host} (machine {self.machine_id}) for {self.role}, profile {self.profile}',
            f'  {self.detail}',
            *(f'  {name}: {fact}' for name, fact in facts.items() if fact is not None),
        ])


class _Failed(Exception):
    """The trial ended without what it has to show; the message says what is missing."""


@dataclass(frozen=True)
class _Plan:
    """A trial that may start: the host as its grant would be if it were enabled, and what this workstation runs."""

    target: AgentHostTarget
    profile: WorkerProfile
    runtime: WorkstationRuntime
    deployed_sha: DeployedSha
    code_checkout: Path


@dataclass(frozen=True)
class _Nowhere:
    """The local executor of a trial: a run here would show nothing about the host."""

    async def execute(self, spec: AgentAttemptSpec, context: AttemptContext) -> AgentResult:
        raise AttemptRefused('a trial runs on the host it is about, or not at all')


@dataclass(frozen=True)
class _Scratch:
    """A disposable clone of the project with the change under review on top of its main branch."""

    checkout: Path
    base_sha: str
    artifacts: TaskArtifacts
    task: Mapping[str, object]


class ReviewTrial:
    """One trial of one host. Make a new one for every trial."""

    def __init__(
        self, *, ledger: AgentLedger, usage_gate: UsageGate, cost_store: CostStore, config: OrchestratorConfig,
        deployed_sha: DeployedSha | None, code_checkout: Path | None, env: Mapping[str, str],
    ) -> None:
        """*env* locates the roster and the claude CLI of this workstation."""
        self._ledger = ledger
        self.usage_gate = usage_gate
        self._cost_store = cost_store
        self._config = config
        self._deployed_sha = deployed_sha
        self._code_checkout = code_checkout
        self._env = env
        self.task_id = f'trial-{uuid.uuid4().hex[:12]}'
        self.claimant = f'{self.task_id}/pid={os.getpid()}'
        """Who drives the trial's attempts; recovery leaves them alone while this is among its live claimants."""
        self._decided: list[AgentResult] = []
        """What the attempts on the host returned so far, those the retry loop discards included."""
        self._unplaced: str | None = None
        """Why the last attempt got no host, in the dispatch's words."""

    async def run(self, host_name: str, role: str) -> TrialReport:
        """Review the fixed change on *host_name* as *role*; raises ``TrialRefused`` before any contact."""
        plan = await self._planned(host_name, role)
        with tempfile.TemporaryDirectory(prefix='agent-host-trial-') as directory:
            try:
                scratch = await self._scratch_in(Path(directory))
                result, dispatch = await self._reviewed(plan, scratch)
            except PoolFrozen as frozen:
                if not self._decided:
                    raise TrialRefused(f'no account can be selected for it now: {frozen}') from frozen
                return self._report(plan, result=self._decided[-1], detail=(
                    f'no account is left to finish it after {len(self._decided)} attempt(s) there, '
                    f'which spent {self._spent_usd:.2f} USD together: {frozen}'))
            except (_Failed, AttemptInterrupted, AttemptUnresolved, AllAccountsCappedException) as failed:
                return self._report(plan, str(failed))
            except AttemptRefused as refused:
                return self._report(plan, self._unplaced or str(refused))
            try:
                verdict = _verdict_of(result, scratch.artifacts.read_verdict(role), role)
            except _Failed as failed:
                return self._report(plan, str(failed), result=result)
            try:
                attempt = await self._reaped(dispatch)
                await self._ledger.record_trial(_receipt_of(plan, attempt, result))
            except _Failed as failed:
                return self._report(plan, str(failed), result=result, verdict=verdict)
            except LedgerUnavailable as unavailable:
                return self._report(plan, result=result, verdict=verdict, detail=(
                    f'the review passed, but the journal could not take its receipt: {unavailable}'))
        return self._report(plan, result=result, verdict=verdict, qualified=True, detail=(
            f'it holds for claude {plan.runtime.cli_version}, the approved files and the policy of the profile '
            'as they are now'))

    def _report(
        self, plan: _Plan, detail: str, *, result: AgentResult | None = None, verdict: str | None = None,
        qualified: bool = False,
    ) -> TrialReport:
        """What the trial showed, with the facts of the attempt that returned *result* and the spend of all of them."""
        report = TrialReport(
            host=plan.target.name, machine_id=plan.target.host.machine_id, role=plan.profile.role.name,
            profile=plan.profile.name, qualified=qualified, detail=detail, verdict=verdict,
            attempts=len(self._decided), spent_usd=self._spent_usd)
        if result is None:
            return report
        return dataclasses.replace(
            report, request_id=None if result.remote_attempt is None else result.remote_attempt.request_id,
            session_id=result.session_id, account=result.account_name, cost_usd=result.cost_usd,
            duration_ms=result.duration_ms, transcript=self._transcript(result.session_id))

    @property
    def _spent_usd(self) -> float:
        return sum(result.cost_usd for result in self._decided)

    # --- Before any contact ---

    async def _planned(self, host_name: str, role: str) -> _Plan:
        """Everything the trial needs, or ``TrialRefused``."""
        profile = profile_of_role(role)
        if profile is None:
            raise TrialRefused(f'no worker runs role {role}')
        if self._deployed_sha is None or self._code_checkout is None:
            raise TrialRefused('this process cannot read the commit it runs, and a worker has to run the same one')
        try:
            target = await asyncio.to_thread(self._as_if_enabled, host_name)
            runtime = await asyncio.to_thread(workstation_runtime, Path(target.host.approved_files), self._env)
            snapshot = await self._ledger.snapshot()
        except (AgentHostsError, RuntimeUnreadable, LedgerUnavailable) as unusable:
            raise TrialRefused(str(unusable)) from unusable
        if (refusal := refusal_on(target, snapshot, role, lambda target, role: True)) is not None:
            raise TrialRefused(refusal.detail)
        if self.usage_gate.active_account_name is None:
            raise TrialRefused('no account can be selected for it now')
        return _Plan(target, profile, runtime, self._deployed_sha, self._code_checkout)

    def _as_if_enabled(self, host_name: str) -> AgentHostTarget:
        target = load_agent_hosts(self._env).target(host_name, self._config.fused_memory.project_id)
        if missing := target.grant.missing_trust:
            raise TrialRefused(f'{host_name}: its grant withholds trust in {", ".join(missing)}')
        grant = target.grant.model_copy(update={'enabled': True})
        host = target.host.model_copy(update={'projects': {target.project_id: grant}})
        return dataclasses.replace(target, host=host, grant=grant)

    # --- The change under review ---

    async def _scratch_in(self, directory: Path) -> _Scratch:
        checkout = directory / self.task_id
        await _git(
            directory, 'clone', '-q', '--shared', '--branch', self._config.git.main_branch,
            str(self._config.project_root), str(checkout))
        base_sha = await _git(checkout, 'rev-parse', 'HEAD')
        for name, text in _CHANGE.items():
            file = checkout / name
            file.parent.mkdir(exist_ok=True)
            file.write_text(text)
        await _git(checkout, 'add', '--force', '--', *_CHANGE)
        await _git(
            checkout, '-c', 'user.name=agent-host trial', '-c', 'user.email=agent-host-trial@localhost',
            '-c', 'commit.gpgsign=false', '-c', 'core.hooksPath=/dev/null', 'commit', '-q', '-m', _TITLE)
        artifacts = TaskArtifacts.for_task(checkout, self.task_id)
        artifacts.init(self.task_id, _TITLE, _DESCRIPTION, base_commit=base_sha)
        artifacts.write_plan({
            'task_id': self.task_id, 'title': _TITLE, 'analysis': _DESCRIPTION, 'files': list(_CHANGE),
            'prerequisites': [], 'design_decisions': [], 'reuse': [],
            'steps': [
                {'id': 'step-1', 'type': 'test', 'status': 'done', 'description': 'Test both behaviours of bounded().'},
                {'id': 'step-2', 'type': 'impl', 'status': 'done', 'description': 'Add bounded().'},
            ]})
        task = {'id': self.task_id, 'title': _TITLE, 'description': _DESCRIPTION, 'metadata': {'files': list(_CHANGE)}}
        return _Scratch(checkout, base_sha, artifacts, task)

    async def _prompt(self, scratch: _Scratch, role: str) -> str:
        subject = await gather_review_subject(
            scratch.checkout, scratch.base_sha, task=scratch.task, plan=scratch.artifacts.read_plan(),
            plan_absent_reason='', conventions_relpath=self._config.review.briefing_path)
        return render_context_complete_review(
            reviewer_type=role, subject=subject, context='', amendment_suggestions=None,
            task_block=f'**ID:** {self.task_id}\n**Title:** {_TITLE}\n\n{_DESCRIPTION}')

    # --- The review there ---

    async def _reviewed(self, plan: _Plan, scratch: _Scratch) -> tuple[AgentResult, AgentDispatch]:
        """The reviewer's result, charged and settled, and the dispatch it came through."""
        config, name = self._config, plan.profile.role.name
        [role] = [role for role in reviewers_for(ReviewBriefing.CONTEXT_COMPLETE) if role.name == name]
        dispatch = self._dispatch(plan, scratch)
        session = self._session(dispatch, scratch)

        async def decided(result: AgentResult, returned: bool) -> None:
            self._decided.append(result)
            await session.decided(result, returned)

        result = await invoke_with_cap_retry(
            self.usage_gate, f'Trial of {plan.target.name} [{name}]',
            config_dir=TaskConfigDir(self.task_id, base_dir=scratch.checkout / '.task'),
            cost_store=self._cost_store, run_id=self.task_id, project_id=config.fused_memory.project_id,
            role=TRIAL_COST_ROLE, resume_on_cap_hit=False, park_on_frozen_pool=False,
            on_attempt_decided=decided,
            invoke_fn=AttemptLauncher(
                executor=session, project_id=config.fused_memory.project_id, task_id=self.task_id,
                claimant=self.claimant, role=name, billing=BillingMode.POOL),
            prompt=await self._prompt(scratch, name), system_prompt=role.system_prompt, cwd=scratch.checkout,
            model=config.models.reviewer, effort=config.effort.reviewer, max_turns=config.max_turns.reviewer,
            max_budget_usd=config.budgets.reviewer, timeout_seconds=config.timeouts.reviewer,
            startup_grace_secs=config.timeouts.startup_grace_secs,
            server_error_startup_grace_secs=config.timeouts.server_error_startup_grace_secs,
            working_idle_secs=config.timeouts.working_idle_secs, absolute_cap_secs=config.absolute_cap_secs(name),
            allowed_tools=role.allowed_tools or None, disallowed_tools=role.disallowed_tools or None,
            mcp_config={}, strict_mcp_config=True, required_mcp_servers=required_session_servers(role),
            claude_md_in_system_prompt=name in config.claude_md_in_system_prompt, codex_auth=config.codex_auth,
            output_schema=None, sandbox_modules=[], sandbox_extras=None, canon_root='', prices=None,
            pytest_record_dir=None, session_id=str(uuid.uuid4()), resume_session_id=None,
            env_overrides=dict(config.role_env_overrides.get(name, {})), spawn_env={'CLAUDE_SPAWN_ROLE': name})
        if result.remote_attempt is None or not await self._cost_store.attempt_is_charged(
                result.remote_attempt.request_id):
            raise _Failed('the review ran, but its cost could not be recorded; recovery settles it')
        await session.charged(result)
        return result, dispatch

    def _dispatch(self, plan: _Plan, scratch: _Scratch) -> AgentDispatch:
        """The production dispatch, over the one host and the scratch clone."""
        only = AgentHosts(source=Path('the trial'), hosts={plan.target.name: plan.target.host})
        return AgentDispatch(
            ledger=self._ledger, factory_sha=plan.deployed_sha.sha, emit=self._note,
            project_root=self._config.project_root,
            hosts=AgentPool(
                self._ledger, project_id=plan.target.project_id, hosts=only,
                judge_trials=lambda trials: lambda target, role: True),
            transport=AgentTransport.for_project(
                self._config.project_root, ledger=self._ledger, deployed_sha=plan.deployed_sha,
                code_checkout=plan.code_checkout, push_from=scratch.checkout),
            publisher=ReviewPublisher(
                self._ledger, AttemptCharges(lambda: self._cost_store),
                lambda task_id: workspace_of_task(
                    scratch.checkout.parent, task_id, archive_root=self._archive_root())))

    def _session(self, dispatch: AgentDispatch, scratch: _Scratch) -> SessionDispatch:
        async def base() -> str:
            return scratch.base_sha
        return dispatch.session(_Nowhere(), AttemptSite(
            artifacts=scratch.artifacts, base=base, pooled=False, archive_root=self._archive_root,
            run_id=self.task_id, charge_role=TRIAL_COST_ROLE, account_name_of=self.usage_gate.account_name_of))

    def _note(self, event_type: EventType, *, task_id: str, role: str, data: dict[str, object]) -> None:
        if event_type is EventType.agent_attempt_placed and data['host'] is None:
            self._unplaced = str(data['detail'])

    # --- After it ---

    async def _reaped(self, dispatch: AgentDispatch) -> AttemptRecord:
        """Have the host delete what it holds of this trial, and return the attempt that was reviewed last."""
        mine = [
            record for record in (await self._ledger.snapshot()).attempts if record.identity.task_id == self.task_id]
        for record in mine:
            try:
                await dispatch.transport.reap(record.ref)
            except Exception as kept:
                raise _Failed(f'the host still holds attempt {record.ref.request_id}: {kept}') from kept
        return mine[-1]

    def _archive_root(self) -> Path | None:
        return archive_root_for(self._config.transcript_archive, self._config.project_root)

    def _transcript(self, session_id: str) -> str | None:
        root = self._archive_root()
        archived = None if root is None else durable_archive_path(root, self.task_id, session_id)
        return None if archived is None else str(archived)


def _receipt_of(plan: _Plan, attempt: AttemptRecord, result: AgentResult) -> TrialReceipt:
    host = plan.target.host
    return TrialReceipt(
        project_id=plan.target.project_id, host=plan.target.name, machine_id=host.machine_id,
        principal=host.principal, profile=plan.profile.name, profile_policy=policy_of(plan.profile),
        runtime=plan.runtime, request_id=attempt.ref.request_id, session_id=result.session_id,
        account_name=result.account_name, cost_usd=result.cost_usd, qualified_at=datetime.now(UTC))


def _verdict_of(result: AgentResult, envelope: object, role: str) -> str:
    """The verdict of a review that did all it has to, or ``_Failed``."""
    if result.timed_out:
        raise _Failed('the reviewer timed out')
    if not result.success:
        raise _Failed(f'the reviewer failed: {json.dumps(result.output[:300])}')
    payload = envelope.get('verdict') if isinstance(envelope, dict) else None
    verdict = payload.get('verdict') if isinstance(payload, dict) else None
    if verdict not in _VERDICTS:
        raise _Failed(f'{role} returned no verdict')
    return str(verdict)


async def _git(where: Path, *args: str) -> str:
    done = await run_git(['git', *args], where, timeout=_GIT_TIMEOUT_SECS)
    if done.returncode != 0:
        raise _Failed(f'the scratch clone could not be made: git exited {done.returncode}: {done.stderr.strip()}')
    return done.stdout.strip()
