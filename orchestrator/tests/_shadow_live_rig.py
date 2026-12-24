"""A live shadow rig: a real production workflow beside a real shadow coordinator (task 5388).

Imported by bare module name (``from _shadow_live_rig import ...``), like
``_shadow_coordinator_doubles``; ``orchestrator/tests/`` has no ``__init__.py``.

PRODUCTION is a real ``TaskWorkflow`` built by ``build_workflow`` in eval mode:
the rig cuts its worktree where ``GitOps`` would, on branch ``task/<id>``, and
hands it over, so the workflow merges nothing. It has a real
``BriefingAssembler``, ``eval_mcp_lifecycle``, ``'true'`` gates and a
``FakeScheduler`` whose task record takes every metadata write, as the task
store's would, so the coordinator reads ``branch_base_sha`` live.

The SHADOW coordinator is the real one, assembled by
``shadow_wiring.build_shadow_coordinator`` over real stores on one tmp
``runs.db``, with the real implementer, architect, consequence and end-to-end
runners. Three of its bindings are fitted to the rig:
- each runner gates its cells with ``'true'``, as production is gated here,
  and the architect runner asks ``LiveAgents`` for its architect and plan judge;
- production's plan is read where an eval-mode workflow keeps it, its lane root,
  and each read the coordinator makes is recorded;
- the isolation probe and the host sample are pinned only when a row says so.

Only the agent subprocess is faked, at ``orchestrator.workflow.invoke_agent``,
and it serves both sides: the eval worktree and production's are told apart by
the cwd each invocation is handed. That seam is ``invoke_with_cap_retry``'s
``invoke_fn``, so a cell's cap waits, fail-overs and resumes run for real
through whatever gate the rig lends the coordinator. An architect handed an
eval worktree is a candidate's leg 1: it writes the rig plan, or declines when
``declines`` is set; the same answer serves an end-to-end cell's own architect.

Each released eval worktree's iteration log is read just before its removal,
so a row can read what a cell's sessions recorded after the cell is gone.
"""

from __future__ import annotations

import asyncio
import copy
import dataclasses
import json
import subprocess
from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import pytest
from _eval_config_lookup import named_eval_config
from _git_fixtures import seed_repo
from _orch_helpers import build_usage_gate, wait_responsive
from _workflow_helpers import AgentStub, FakeScheduler, agent_side_artifacts
from shared.account_state import AccountPhase, AccountState
from shared.cap_markers import REAL_CLI_CAP_HIT_MESSAGES
from shared.config_models import AccountConfig
from shared.cost_store import CostStore
from shared.eval_lane import is_eval_worktree_path
from shared.psi import PsiSample
from shared.task_metadata_wire import MetadataMode
from shared.task_read import TaskAbsent, TaskFound
from shared.testing import drive_to
from shared.usage_gate import UsageGate

from orchestrator import shadow_wiring
from orchestrator.agents.briefing import IMPLEMENTER_ACTIONS, BriefingAssembler
from orchestrator.agents.invoke import AgentResult
from orchestrator.agents.token_pricing import TokenUsage
from orchestrator.artifacts import IterationEntry, TaskArtifacts
from orchestrator.config import (
    GitConfig,
    OrchestratorConfig,
    PsiAdmissionConfig,
    SandboxConfig,
    ShadowEvalConfig,
)
from orchestrator.evals.architect_eval import open_eval_artifacts
from orchestrator.evals.judge import PlanQualityVerdict
from orchestrator.evals.measurement import Scored
from orchestrator.evals.runner import build_eval_orch_config, eval_mcp_lifecycle
from orchestrator.evals.shadow_architect_runner import ArchitectShadowRunner
from orchestrator.evals.shadow_cell import CELL_TIP_REF_NAMESPACE
from orchestrator.evals.shadow_runner import (
    ConsequenceShadowRunner,
    EndToEndShadowRunner,
    ImplementerShadowRunner,
)
from orchestrator.evals.snapshots import cleanup_eval_worktree, eval_worktree_root
from orchestrator.event_store import EventStore, EventType
from orchestrator.git_ops import GitOps
from orchestrator.harness import task_report_from_run
from orchestrator.implementer_brief_variant import ImplementerBriefVariant
from orchestrator.run_reports import TaskReport
from orchestrator.run_store import RunStore, ShadowCell, ShadowCellQuery
from orchestrator.scheduler import TaskAssignment
from orchestrator.shadow_eval import ShadowCoordinator
from orchestrator.shadow_types import ShadowCellState, ShadowShape
from orchestrator.workflow import TaskWorkflow, build_workflow
from orchestrator.workflow_types import TerminalReport

PROJECT_ID = 'dark_factory'
RUN_ID = 'run-shadow-live'
TASK_ID = '4242'
CANDIDATES = ('claude-sonnet-max', 'claude-opus-high')
PRODUCTION_IMPLEMENTER = 'claude-sonnet-max'
TRUE_GATES: Mapping[str, str] = {'test': 'true', 'lint': 'true', 'typecheck': 'true'}
COMPLETED_AT = '2026-12-08T12:00:00+00:00'
ONE_STEP_ACTION = IMPLEMENTER_ACTIONS[ImplementerBriefVariant.ONE_STEP]
HELD_STATES = frozenset(state for state in ShadowCellState if state.held_by_run)
# Charged in loop-responsive time by wait_responsive, not wall-clock time.
HOLD_WAIT_SECS = 60.0


def _git(cwd: Path, *args: str) -> str:
    return subprocess.run(
        ['git', *args], cwd=cwd, check=True, capture_output=True, text=True,
    ).stdout.strip()


def head_of(worktree: Path) -> str:
    return _git(worktree, 'rev-parse', 'HEAD')


def is_detached(worktree: Path) -> bool:
    return subprocess.run(
        ['git', 'symbolic-ref', '-q', 'HEAD'], cwd=worktree, capture_output=True,
    ).returncode != 0


def refs_of(repo: Path) -> str:
    return _git(repo, 'for-each-ref')


def refs_naming(repo: Path, cell: ShadowCell) -> list[str]:
    """*repo*'s ``for-each-ref`` lines that name *cell*."""
    return [line for line in refs_of(repo).splitlines() if cell.cell_id in line]


def tip_ref_line(cell: ShadowCell) -> str:
    """The ``for-each-ref`` line of the ref keeping a workflow *cell*'s final tip, its only ref."""
    assert cell.tip_sha is not None, f'cell {cell.cell_id} kept no tip'
    return f'{cell.tip_sha} commit\t{CELL_TIP_REF_NAMESPACE}{cell.cell_id}'


def rig_plan(steps: int = 2) -> dict:
    """The plan production's architect writes: each step writes and commits one file."""
    items = [
        {'id': f'step-{n}', 'type': 'impl', 'description': f'write step-{n}.txt',
         'status': 'pending', 'commit': None}
        for n in range(1, steps + 1)
    ]
    return {
        'task_id': TASK_ID,
        'title': 'Write one file per step',
        'files': [f'{item["id"]}.txt' for item in items],
        'analysis': 'Each step writes and commits one file.',
        'prerequisites': [],
        'steps': items,
        'design_decisions': [],
        'reuse': [],
        '_finalized_at': '2026-01-01T00:00:00+00:00',
    }


def production_task() -> dict:
    return {
        'id': TASK_ID,
        'title': 'Write one file per step',
        'description': 'A live task the shadow coordinator samples.',
        'status': 'pending',
        'metadata': {'files': rig_plan()['files']},
        'dependencies': [],
    }


def saturated_host() -> tuple[PsiAdmissionConfig, PsiSample]:
    """An enabled host gate and a sample over its one armed threshold."""
    gate = PsiAdmissionConfig(enabled=True, mem_full_avg10=10.0)
    sample = PsiSample(cpu_some10=0.0, mem_some10=0.0, mem_full10=95.0, io_some10=0.0, read_ok=True)
    return gate, sample


def shadow_config(*candidates: str, **fields: Any) -> ShadowEvalConfig:
    names = list(candidates or CANDIDATES)
    return ShadowEvalConfig(**{
        'enabled': True,
        'shapes': [ShadowShape.IMPLEMENTER],
        'candidates': names,
        'sample_rate': 1.0,
        **fields,
    })


POOL_TOKENS = ('tok-a', 'tok-b')
"""The OAuth tokens of the two accounts a rig gate leases, account A first."""


def two_account_gate(
    *,
    wait_for_reset: bool = False,
    probe: Callable[[AccountState], Awaitable[bool]] | None = None,
    probe_interval_secs: int = 300,
    max_probe_interval_secs: int = 1800,
) -> UsageGate:
    """A real UsageGate over two accounts, A then B, as the harness's own gate would be.

    With *wait_for_reset* each capped account is probed again on the gate's
    backoff, and *probe* answers whether it is open: by default at once.
    """
    return build_usage_gate(
        [AccountConfig(name='max-a', oauth_token_env='SHADOW_RIG_TOKEN_A'),
         AccountConfig(name='max-b', oauth_token_env='SHADOW_RIG_TOKEN_B')],
        list(POOL_TOKENS),
        wait_for_reset=wait_for_reset,
        probe=probe,
        probe_interval_secs=probe_interval_secs,
        max_probe_interval_secs=max_probe_interval_secs,
    )


def probe_blocked_until(thaw: asyncio.Event) -> Callable[[AccountState], Awaitable[bool]]:
    """A resume probe that finds its account open only once *thaw* is set."""

    async def probe(_account: AccountState) -> bool:
        await thaw.wait()
        return True

    return probe


async def freeze_pool(gate: UsageGate, *, reset_in: timedelta) -> None:
    """Cap every account of *gate* until *reset_in* from now: a Claude pool with nothing to lease.

    The reset is rounded up to the next whole minute, as ``drive_to`` requires.
    """
    due = datetime.now(UTC) + reset_in
    resets_at = due.replace(second=0, microsecond=0)
    if resets_at < due:
        resets_at += timedelta(minutes=1)
    for name in gate.account_names:
        drive_to(gate, name, AccountPhase.CAPPED, resets_at=resets_at)
    assert pool_frozen(gate)


def pool_frozen(gate: UsageGate) -> bool:
    """Whether a Claude invocation would have to park on *gate* right now."""
    soonest = gate.soonest_resets_at
    return (
        gate.capped_account_names == gate.account_names
        and soonest is not None
        and datetime.now(UTC) < soonest
    )


@dataclass(frozen=True)
class ImplementerCall:
    cwd: Path
    prompt: str
    shadow: bool
    backend: str
    oauth_token: str | None
    session_id: str | None
    resume_session_id: str | None


@dataclass(frozen=True)
class Invocation:
    role: str
    cwd: Path
    model: str | None = None
    effort: str | None = None


ShadowScript = Callable[[ImplementerCall, Mapping[str, Any]], AgentResult | None]
"""How a shadow implementer answers instead of obeying its brief; ``None`` obeys."""


_PROGRESSED_SESSION = (
    {'type': 'user', 'content': 'execute the plan'},
    {'type': 'assistant', 'message': {'role': 'assistant', 'content': [
        {'type': 'text', 'text': 'reading the plan'},
        {'type': 'tool_use', 'name': 'Read', 'input': {'file_path': '.task/plan.json'}},
    ]}},
)


def _write_transcript(config_dir: Path, session_id: str) -> None:
    """A transcript with work in it, where the CLI keeps one, so the session is resumable."""
    path = config_dir / 'projects' / 'shadow-rig' / f'{session_id}.jsonl'
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(''.join(json.dumps(record) + '\n' for record in _PROGRESSED_SESSION))


def cap_first_shadow_session() -> ShadowScript:
    """The first shadow implementer session is capped mid-work on its account; every later one obeys."""
    capped: list[str] = []

    def script(call: ImplementerCall, kwargs: Mapping[str, Any]) -> AgentResult | None:
        if capped or call.session_id is None:
            return None
        capped.append(call.session_id)
        if kwargs.get('config_dir') is not None:
            _write_transcript(Path(kwargs['config_dir']), call.session_id)
        return AgentResult(
            success=False, output=REAL_CLI_CAP_HIT_MESSAGES[0], session_id=call.session_id,
            cost_usd=0.4, turns=3, duration_ms=90_000,
        )

    return script


def observe_shadow_sessions(
    observation: Callable[[], bool],
    into: list[bool],
    *,
    then: Callable[[], None] | None = None,
) -> ShadowScript:
    """Every shadow implementer session records *observation* at its dispatch, then obeys.

    *then* runs right after each recording, on the event loop the session runs on.
    """

    def script(call: ImplementerCall, kwargs: Mapping[str, Any]) -> None:
        into.append(observation())
        if then is not None:
            then()

    return script


def every_shadow_session(answer: AgentResult | BaseException) -> ShadowScript:
    """Every shadow implementer session answers *answer*, or raises it."""

    def script(call: ImplementerCall, kwargs: Mapping[str, Any]) -> AgentResult:
        if isinstance(answer, BaseException):
            raise answer
        return answer

    return script


class LiveScheduler(FakeScheduler):
    """A FakeScheduler whose task record takes every metadata write, as the task store's does.

    ``metadata_mode='additive'`` seeds a key and never replaces one; ``'replace'``
    swaps the whole blob, so a key the write omits is gone.
    """

    def __init__(self, task: dict) -> None:
        super().__init__()
        self.task_data[str(task['id'])] = copy.deepcopy(task)

    async def update_task(
        self, task_id: str, metadata: str | dict, *, metadata_mode: MetadataMode,
    ) -> bool:
        await super().update_task(task_id, metadata, metadata_mode=metadata_mode)
        fields = json.loads(metadata) if isinstance(metadata, str) else metadata
        record = self.task_data.setdefault(task_id, {'id': task_id, 'metadata': {}})
        if metadata_mode == 'replace':
            record['metadata'] = dict(fields)
            return True
        current = record.setdefault('metadata', {})
        seeding = metadata_mode == 'additive'
        current.update({k: v for k, v in fields.items() if not (seeding and k in current)})
        return True

    async def get_task(self, task_id: str) -> dict | None:
        return copy.deepcopy(self.task_data.get(task_id))

    async def read_task(self, task_id: str) -> TaskFound | TaskAbsent:
        task = await self.get_task(task_id)
        return TaskAbsent() if task is None else TaskFound(task)


@dataclass(frozen=True)
class PlanRead:
    """One read of production's plan by the coordinator, and the plan it got."""

    task_id: str
    plan: dict | None


class PlanReads:
    """The coordinator's production plan reader, recording every read and its answer."""

    def __init__(self, read_plan: Callable[[str], dict | None]) -> None:
        self._read_plan = read_plan
        self.reads: list[PlanRead] = []

    def __call__(self, task_id: str) -> dict | None:
        plan = self._read_plan(task_id)
        self.reads.append(PlanRead(task_id, copy.deepcopy(plan)))
        return plan


async def _obey(cwd: Path, *, one_step: bool) -> AgentResult:
    """Complete the first pending item under the one-step action, otherwise every one."""
    artifacts = agent_side_artifacts(cwd)
    pending = artifacts.get_pending_steps()
    for item in pending[:1] if one_step else pending:
        (cwd / f'{item["id"]}.txt').write_text(f'{item["id"]}\n')
        await asyncio.to_thread(_git, cwd, 'add', '-A')
        await asyncio.to_thread(_git, cwd, 'commit', '-m', f'Complete {item["id"]}')
        sha = await asyncio.to_thread(_git, cwd, 'rev-parse', 'HEAD')
        artifacts.update_step_status(item['id'], 'done', commit=sha)
    return AgentResult(success=True, output='Completed', cost_usd=1.0)


class LiveAgents(AgentStub):
    """Every agent of both runs: the architect writes the rig plan, the implementer obeys its brief.

    An implementer handed an eval worktree is a shadow one; while ``hold``
    is set it waits there until ``release``. An architect handed an eval
    worktree writes where the architect eval reads, and declines instead when
    ``declines`` is set. Reviewers and the workflow judge are ``AgentStub``'s;
    ``judge_plan`` scores a candidate's plan. Every answer to an eval worktree
    carries its role's ``tokens_by_role`` usage, when it has one.
    """

    def __init__(self, plan: dict) -> None:
        super().__init__()
        self.plan = plan
        self.invocations: list[Invocation] = []
        self.implementer_calls: list[ImplementerCall] = []
        self.shadow_script: ShadowScript | None = None
        self.declines = False
        self.tokens_by_role: dict[str, TokenUsage] = {}
        self._gate: asyncio.Event | None = None
        self._held: list[Path] = []
        self._held_changed = asyncio.Condition()

    async def invoke_agent(self, **kwargs: Any) -> AgentResult:
        role = self._detect_role(kwargs['system_prompt'])
        cwd = Path(kwargs['cwd'])
        self.invocations.append(Invocation(
            role=role, cwd=cwd, model=kwargs.get('model'), effort=kwargs.get('effort'),
        ))
        result = await self._answer(role, cwd, kwargs)
        tokens = self.tokens_by_role.get(role)
        if tokens is None or not is_eval_worktree_path(cwd):
            return result
        return dataclasses.replace(result, **dataclasses.asdict(tokens))

    async def judge_plan(
        self, _plan: dict, _reference_diff: str, _task: dict, *, usage_gate: UsageGate | None,
    ) -> Scored[PlanQualityVerdict]:
        return Scored(PlanQualityVerdict(plan_quality=0.8, per_criterion={}, reasoning='rig'), cost_usd=0.25)

    def invocations_under(self, root: Path, role: str) -> list[Invocation]:
        return [inv for inv in self.invocations if inv.role == role and is_under(inv.cwd, root)]

    def shadow_invocations(self, role: str) -> int:
        """How many invocations of *role* an eval worktree was handed."""
        return sum(1 for inv in self.invocations if inv.role == role and is_eval_worktree_path(inv.cwd))

    async def _answer(self, role: str, cwd: Path, kwargs: dict[str, Any]) -> AgentResult:
        if role == 'architect':
            return self._candidate_plan(cwd) if is_eval_worktree_path(cwd) else self._write_plan(cwd)
        if role != 'implementer':
            return await super().invoke_agent(**kwargs)
        call = ImplementerCall(
            cwd=cwd,
            prompt=kwargs['prompt'],
            shadow=is_eval_worktree_path(cwd),
            backend=kwargs.get('backend', 'claude'),
            oauth_token=kwargs.get('oauth_token'),
            session_id=kwargs.get('session_id'),
            resume_session_id=kwargs.get('resume_session_id'),
        )
        self.implementer_calls.append(call)
        if call.shadow and self._gate is not None:
            await self._wait_at_gate(cwd, self._gate)
        answer = self.shadow_script(call, kwargs) if call.shadow and self.shadow_script else None
        if answer is not None:
            return answer
        return await _obey(cwd, one_step=ONE_STEP_ACTION in call.prompt)

    def _write_plan(self, cwd: Path) -> AgentResult:
        self.calls.append('architect')
        path = agent_side_artifacts(cwd).artifact_path('plan.json')
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps({**self.plan, '_schema_version': 1}, indent=2) + '\n')
        return AgentResult(success=True, output='Plan created', cost_usd=0.5)

    def _candidate_plan(self, cwd: Path) -> AgentResult:
        artifacts = open_eval_artifacts(cwd)
        if self.declines:
            artifacts.write_already_done('a' * 40, 'the work already landed')
        else:
            artifacts.write_plan(copy.deepcopy(self.plan))
        return AgentResult(success=True, output='Plan created', cost_usd=0.5)

    async def _wait_at_gate(self, cwd: Path, gate: asyncio.Event) -> None:
        async with self._held_changed:
            self._held.append(cwd)
            self._held_changed.notify_all()
        await gate.wait()

    def hold(self) -> None:
        self._gate = asyncio.Event()

    def release(self) -> None:
        if self._gate is not None:
            self._gate.set()

    async def until_held(self, count: int) -> list[Path]:
        """Wait until *count* shadow implementers wait at the hold; the cwds they were handed.

        Charged in event-loop-responsive time: before the hold each cell cuts
        a worktree and sets up its eval, which a loaded host stretches.
        """
        return await wait_responsive(
            self._held_at_least(count), timeout=HOLD_WAIT_SECS, label=f'{count} shadow implementer(s) held',
        )

    async def _held_at_least(self, count: int) -> list[Path]:
        async with self._held_changed:
            await self._held_changed.wait_for(lambda: len(self._held) >= count)
            return list(self._held)

    def shadow_calls(self) -> list[ImplementerCall]:
        return [call for call in self.implementer_calls if call.shadow]

    def production_roles(self, repo: Path) -> list[str]:
        """The roles production invoked, in order, in the run whose repo is *repo*."""
        return [inv.role for inv in self.invocations if is_under(inv.cwd, repo)]


def _gated_runner(*args: Any, **kwargs: Any) -> ImplementerShadowRunner:
    """The real runner, its cells gated by ``'true'`` as production's are in this rig."""
    return ImplementerShadowRunner(*args, verify_commands=lambda _project: dict(TRUE_GATES), **kwargs)


def _architect_runner(agents: LiveAgents) -> Callable[..., ArchitectShadowRunner]:
    """The real leg-1 runner, gated by ``'true'``, asking *agents* for its architect and judge."""

    def build(*args: Any, **kwargs: Any) -> ArchitectShadowRunner:
        return ArchitectShadowRunner(
            *args, verify_commands=lambda _project: dict(TRUE_GATES),
            invoke=agents.invoke_agent, judge=agents.judge_plan, **kwargs,
        )

    return build


def _consequence_runner(*args: Any, **kwargs: Any) -> ConsequenceShadowRunner:
    """The real leg-2 runner, its cells gated by ``'true'``."""
    return ConsequenceShadowRunner(*args, verify_commands=lambda _project: dict(TRUE_GATES), **kwargs)


def _end_to_end_runner(*args: Any, **kwargs: Any) -> EndToEndShadowRunner:
    """The real end-to-end runner, its cells gated by ``'true'``."""
    return EndToEndShadowRunner(*args, verify_commands=lambda _project: dict(TRUE_GATES), **kwargs)


def lane_plan_path(worktree: Path) -> Path:
    """Where an eval-mode workflow in *worktree* keeps its plan: the lane root (``workflow.py::_artifact_roots``)."""
    return TaskArtifacts.meta_root_for(worktree.parent, worktree.name) / 'plan.json'


class Production:
    """One repo and the production task run in it, with or without a shadow coordinator."""

    def __init__(self, root: Path, base: OrchestratorConfig, agents: LiveAgents) -> None:
        self.repo = root / PROJECT_ID
        self.config = base.model_copy(update={'project_root': self.repo})
        self.git_ops = GitOps(self.config.git, self.repo)
        self.worktree = self.git_ops.worktree_base / TASK_ID
        self.scheduler = LiveScheduler(production_task())
        self.events = EventStore(root / 'runs.db', RUN_ID)
        self.merge_queue: asyncio.Queue = asyncio.Queue()
        self.agents = agents

    @property
    def base_sha(self) -> str:
        return head_of(self.repo)

    def cut_worktree(self) -> None:
        _git(self.repo, 'worktree', 'add', '-b', f'task/{TASK_ID}', str(self.worktree))

    def plan_path(self, _task_id: str) -> Path:
        return lane_plan_path(self.worktree)

    def read_plan(self, task_id: str) -> dict | None:
        path = self.plan_path(task_id)
        return json.loads(path.read_text()) if path.is_file() else None

    def workflow(self, coordinator: ShadowCoordinator | None) -> TaskWorkflow:
        orch = build_eval_orch_config(
            named_eval_config(PRODUCTION_IMPLEMENTER),
            {'id': TASK_ID, 'project_root': str(self.repo)},
            base_config=self.config,
        )
        workflow = build_workflow(
            assignment=TaskAssignment(task_id=TASK_ID, task=production_task(), modules=['lib']),
            config=orch,
            git_ops=self.git_ops,
            scheduler=self.scheduler,
            briefing=BriefingAssembler(orch),
            mcp=eval_mcp_lifecycle(orch),
            merge_queue=self.merge_queue,
            event_store=self.events,
            shadow_coordinator=coordinator,
        )
        workflow.worktree = self.worktree
        return workflow

    async def run(self, coordinator: ShadowCoordinator | None) -> tuple[TaskWorkflow, TerminalReport]:
        workflow = self.workflow(coordinator)
        return workflow, await workflow.run()

    def events_of(self, event_type: EventType) -> list[dict]:
        return self.events.fetch_events_by_type(event_type)


def report_of(workflow: TaskWorkflow, terminal: TerminalReport) -> TaskReport:
    """The slot's TaskReport for this run, its wall clock zeroed and its completion time fixed."""
    assert workflow.artifacts is not None
    report = task_report_from_run(
        TaskAssignment(task_id=TASK_ID, task=production_task(), modules=['lib']),
        terminal,
        workflow.metrics,
        workflow.artifacts.get_review_cycles_total(),
        0.0,
        0,
        block_reason=terminal.reason,
        completed_at=COMPLETED_AT,
    )
    return dataclasses.replace(report, duration_ms=0)


@dataclass
class WiredRun:
    """A production repo with the real coordinator the harness would build for it."""

    production: Production
    coordinator: ShadowCoordinator
    store: RunStore
    plan_reads: PlanReads

    def cells(self, **filters: Any) -> list[ShadowCell]:
        return self.store.find_shadow_cells(ShadowCellQuery(project_id=PROJECT_ID, **filters))

    def events_of(self, event_type: EventType) -> list[dict]:
        return self.production.events_of(event_type)

    async def run(self) -> tuple[TaskWorkflow, TerminalReport]:
        return await self.production.run(self.coordinator)


class LiveShadow:
    """Builds a test's baseline and wired runs from one base config and one set of agents."""

    def __init__(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, costs: CostStore, *, plan_steps: int = 2,
    ) -> None:
        self._tmp = tmp_path
        self._monkeypatch = monkeypatch
        self._costs = costs
        self._wired: list[WiredRun] = []
        self.agents = LiveAgents(rig_plan(plan_steps))
        self.usage_gate: UsageGate | None = None
        self.released_logs: dict[Path, list[IterationEntry]] = {}
        self._baseline: Production | None = None
        monkeypatch.setattr('orchestrator.workflow.invoke_agent', self.agents.invoke_agent)
        monkeypatch.setattr(shadow_wiring, 'ImplementerShadowRunner', _gated_runner)
        monkeypatch.setattr(shadow_wiring, 'ArchitectShadowRunner', _architect_runner(self.agents))
        monkeypatch.setattr(shadow_wiring, 'ConsequenceShadowRunner', _consequence_runner)
        monkeypatch.setattr(shadow_wiring, 'EndToEndShadowRunner', _end_to_end_runner)
        monkeypatch.setattr(
            'orchestrator.evals.shadow_cell.cleanup_eval_worktree', self._read_log_then_cleanup,
        )

    async def _read_log_then_cleanup(self, project_root: Path, worktree: Path) -> None:
        entries, corrupted = agent_side_artifacts(worktree).read_iteration_entries()
        assert corrupted == []
        self.released_logs[worktree] = entries
        await cleanup_eval_worktree(project_root, worktree)

    def base_config(
        self,
        shadow: ShadowEvalConfig,
        *,
        psi: PsiAdmissionConfig | None = None,
        sandbox: SandboxConfig | None = None,
    ) -> OrchestratorConfig:
        fields: dict[str, Any] = {
            'max_concurrent_tasks': 1,
            'git': GitConfig(main_branch='main', branch_prefix='task/', remote='origin',
                             worktree_dir='.worktrees'),
            'test_command': TRUE_GATES['test'],
            'lint_command': TRUE_GATES['lint'],
            'type_check_command': TRUE_GATES['typecheck'],
            'shadow_eval': shadow,
            'psi_admission': psi or PsiAdmissionConfig(enabled=False),
        }
        if sandbox is not None:
            fields['sandbox'] = sandbox
        project_root = self._tmp / PROJECT_ID
        project_root.mkdir(exist_ok=True)
        return OrchestratorConfig(project_root=project_root, **fields)

    def production(self, name: str, base: OrchestratorConfig) -> Production:
        root = self._tmp / name
        production = Production(root, base, self.agents)
        seed_repo(production.repo)
        production.cut_worktree()
        return production

    async def baseline(self, base: OrchestratorConfig) -> TaskReport:
        """The production run with no coordinator: the TaskReport every wired run must equal."""
        self._baseline = self.production('baseline', base)
        workflow, terminal = await self._baseline.run(None)
        return report_of(workflow, terminal)

    def production_unchanged(self, wired: WiredRun) -> bool:
        """Whether the wired production invoked the same roles, in order, as the baseline did."""
        assert self._baseline is not None, 'run the baseline first'
        roles = self.agents.production_roles
        return roles(wired.production.repo) == roles(self._baseline.repo)

    def wire(
        self,
        base: OrchestratorConfig,
        *,
        isolation: bool | None = True,
        host: PsiSample | None = None,
    ) -> WiredRun:
        """A production repo and its coordinator; ``isolation=None`` runs the real probe."""
        production = self.production('wired', base)
        plan_reads = PlanReads(production.read_plan)
        self._monkeypatch.setattr(
            shadow_wiring, 'production_plan_reader', lambda _git_ops: plan_reads,
        )
        if isolation is not None:
            self._monkeypatch.setattr(shadow_wiring, 'shadow_isolation_available', lambda _config: isolation)
        if host is not None:
            self._monkeypatch.setattr(shadow_wiring, 'read_psi_sample', lambda **_: host)
        store = RunStore(self._tmp / 'wired' / 'runs.db')
        coordinator = shadow_wiring.build_shadow_coordinator(
            production.config,
            run_store=store,
            event_store=production.events,
            cost_store=self._costs,
            escalation_queue=None,
            scheduler=production.scheduler,
            git_ops=production.git_ops,
            usage_gate=self.usage_gate,
            run_id=RUN_ID,
        )
        assert coordinator is not None
        wired = WiredRun(
            production=production, coordinator=coordinator, store=store, plan_reads=plan_reads,
        )
        self._wired.append(wired)
        return wired

    async def aclose(self) -> None:
        """Let any held shadow implementer go, then close every coordinator this test built."""
        self.agents.release()
        for wired in self._wired:
            await wired.coordinator.aclose()
        if self.usage_gate is not None:
            await self.usage_gate.shutdown()


def fixture_id_of(cell: ShadowCell) -> str:
    return f'shadow_{cell.task_id}_{cell.cell_id}'


def is_under(path: Path, root: Path) -> bool:
    return path.resolve().is_relative_to(root.resolve())


def eval_root_of(production: Production) -> Path:
    return eval_worktree_root(production.repo)
