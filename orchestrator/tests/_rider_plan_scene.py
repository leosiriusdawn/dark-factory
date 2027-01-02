"""The scene the rider suites share: a host, its holder and a held pool, under a real ``TaskWorkflow``.

``_plan`` is driven with the architect dispatch seam (``_invoke``) scripted to write a confirmed
plan, over a ``FakeScheduler`` holding the host, the holder and the held pool, and a real
``EventStore``. Keys are compared at lock depth 12, where a key is the whole file path, unless a
scene asks for :data:`PACKAGE_DEPTH`, where every scene file shares one key.

A rider pass is a second dispatch at the same seam, told apart by its spawn site: a scene scripts
it with *rider_pass*, a callable over the plan's ``TaskArtifacts`` that answers through the real
plan-tools functions. The store's reply comes from :func:`reply_for_mode` unless a scene gives one.

The carries the store already holds are the scene's :class:`HostCarries`, empty until a test adds one.
:func:`planned`, :func:`reviewed` and :func:`submitted` run the host through its PLAN phase, its
review loop and its merge submission.
"""

from __future__ import annotations

import copy
import json
from collections.abc import Awaitable, Callable, Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock, MagicMock

import pytest
from _git import run
from _git_fixtures import RepoSeed, seed_repo
from _orch_helpers import mcp_tool_envelope, metadata_page
from _workflow_helpers import FakeScheduler, _make_git_ops
from shared.cli_result import AgentResult
from shared.followup_items import FollowupItem
from shared.rider_ledger import (
    CarriedHost,
    RiderApplied,
    RiderApplyResult,
    RiderOutcome,
    RiderRelease,
    RiderStamp,
)
from shared.session_trigger import SessionTrigger, SpawnSite
from shared.task_text_fingerprint import task_text_fingerprint

from orchestrator.artifacts import (
    PLAN_BASE_COMMIT_KEY,
    PLAN_SCHEMA_VERSION,
    ReviewAggregation,
    TaskArtifacts,
)
from orchestrator.config import GitConfig, OrchestratorConfig, RidersConfig
from orchestrator.event_store import EventStore, EventType
from orchestrator.module_charter import derive_modules
from orchestrator.workflow import TaskWorkflow, WorkflowOutcome, WorkflowState

LOCK_DEPTH = 12
HOST = 8500
HOLDER = 900
R1, R2, R3, R4 = 8601, 8602, 8603, 8604
A = 'pkg/src/pkg/a.py'
B = 'pkg/src/pkg/b.py'
C = 'pkg/src/pkg/c.py'
D = 'pkg/src/pkg/d.py'
HELD_AT = '2026-12-20T10:00:00+00:00'
CONFIRMED_AT = '2026-12-22T09:00:00+00:00'
ARCHITECT_SUCCESS = AgentResult(success=True, output='done', cost_usd=1.0, duration_ms=1000, turns=3)

Reply = dict[str, Any] | Callable[[dict[str, Any]], dict[str, Any]]
RiderPass = Callable[[TaskArtifacts], AgentResult]
#: At this lock depth every scene file derives one key, so a rider may bring a file the plan lacks.
PACKAGE_DEPTH = 3
RIDER_PASS_SUCCESS = AgentResult(success=True, output='done', cost_usd=0.4, duration_ms=9000, turns=7)
CARRIED_DETAILS = 'Riders: carried'
CLEAN_REVIEW = ReviewAggregation(has_blocking_issues=False, blocking_issues=[], suggestions=[], reviews={})


def held_row(task_id: int, files: list[str]) -> dict[str, Any]:
    """A pending low follow-up parked behind the holder: its record and the holder edge."""
    return {
        'id': str(task_id),
        'title': f'Follow-up {task_id}',
        'status': 'pending',
        'priority': 'low',
        'dependencies': [HOLDER],
        'metadata': {'files': files, 'followup_hold': {'holder': HOLDER, 'held_at': HELD_AT}},
    }


def host_row(priority: str, *, prd: bool) -> dict[str, Any]:
    metadata: dict[str, Any] = {'files': [A, B]}
    if prd:
        metadata['prd_path'] = 'plans/x-prd.md'
    return {
        'id': str(HOST),
        'title': 'Host',
        'description': 'd',
        'status': 'in-progress',
        'priority': priority,
        'dependencies': [],
        'metadata': metadata,
    }


def pool_rows(priority: str, *, prd_host: bool) -> dict[str, dict[str, Any]]:
    rows = [
        host_row(priority, prd=prd_host),
        {
            'id': str(HOLDER), 'title': 'Follow-up holder', 'status': 'pending', 'priority': 'low',
            'dependencies': [],
            'metadata': {'followup_holder': {'project_id': 'dark_factory', 'minted_at': HELD_AT}},
        },
        held_row(R1, [A]),
        held_row(R2, [A, B]),
        held_row(R3, [A, C]),
        held_row(R4, []),
    ]
    return {row['id']: row for row in rows}


def plan_body(**lifecycle: Any) -> dict[str, Any]:
    return {
        'task_id': str(HOST),
        'title': 'Host',
        'analysis': 'a',
        'files': [A, B],
        'prerequisites': [],
        'steps': [
            {'id': 'step-1', 'type': 'test', 'description': 'test', 'status': 'pending', 'commit': None},
            {'id': 'step-2', 'type': 'impl', 'description': 'impl', 'status': 'pending', 'commit': None},
        ],
        'design_decisions': [],
        'reuse': [],
        **lifecycle,
    }


def over_the_wire(reply: Reply) -> Callable[[dict[str, Any]], dict[str, Any]]:
    """*reply*, the verb's own answer, as the JSON-RPC body ``dispatch_tool`` returns; a raise passes through."""
    def answer(arguments: dict[str, Any]) -> dict[str, Any]:
        return mcp_tool_envelope(reply(arguments) if callable(reply) else reply)

    return answer


def item_of(rider_id: int) -> FollowupItem:
    return FollowupItem(key=f'k{rider_id}', summary=f'Follow-up {rider_id}', files=(A,), origin_task='501')


def reply_for_mode(arguments: dict[str, Any]) -> dict[str, Any]:
    """The verb's reply when the store agrees: every accept carried, every decline counted.

    The host text it reads is the scene host's, so its fingerprints are the ones the real verb gives.
    """
    applied = {'accept': RiderApplied.CARRIED, 'decline': RiderApplied.DECLINED}
    recorded = {'observe': RiderApplied.OFFERED, 'shadow': RiderApplied.SHADOW}.get(arguments['mode'])
    outcomes = []
    for offer in arguments['offers']:
        outcome = recorded or applied[offer['verdict']]
        carried = outcome is RiderApplied.CARRIED
        outcomes.append(RiderOutcome(
            rider_id=offer['rider_id'], applied=outcome, merged_keys=(f'k{offer["rider_id"]}',) if carried else (),
        ))
    return host_reply(arguments['host_id'], outcomes)


def host_reply(host_id: int, outcomes: list[RiderOutcome], *, host_details: str | None = None) -> dict[str, Any]:
    """A reply carrying *outcomes*, over a host whose stored details were *host_details* before the carry."""
    carried = [outcome.rider_id for outcome in outcomes if outcome.applied is RiderApplied.CARRIED]
    host = CarriedHost(
        text_fp_before=task_text_fingerprint('d', host_details),
        text_fp_after=task_text_fingerprint('d', CARRIED_DETAILS),
        details=CARRIED_DETAILS,
        followup_items=tuple(item_of(rider_id) for rider_id in carried),
    )
    return RiderApplyResult(
        host_id=host_id, outcomes=tuple(outcomes), host=host if carried else None,
    ).model_dump(mode='json')


CARRY_TOOLS = frozenset({'find_tasks_by_metadata', 'release_rider', 'stamp_rider_deliverability'})


@dataclass
class HostCarries:
    """The store's half of the scene host's carries: each carried rider's declared files.

    It answers the lookup, the release and the stamp as the real verbs do, over a host whose details
    and items are its carried riders and nothing else.
    """

    files: dict[int, tuple[str, ...]] = field(default_factory=dict)

    @property
    def details(self) -> str:
        return f'Riders: {sorted(self.files)}' if self.files else ''

    @property
    def text_fp(self) -> str:
        return task_text_fingerprint('d', self.details)

    def lookup(self, _arguments: dict[str, Any]) -> dict[str, Any]:
        return metadata_page(*(
            {'task_id': rider, 'title': f'Follow-up {rider}', 'metadata': {'files': list(files), 'rider_of': HOST}}
            for rider, files in self.files.items()
        ))

    def release(self, arguments: dict[str, Any]) -> dict[str, Any]:
        before = self.text_fp
        released = self.files.pop(arguments['rider_id'], None) is not None
        host = CarriedHost(
            text_fp_before=before, text_fp_after=self.text_fp, details=self.details,
            followup_items=tuple(item_of(rider) for rider in self.files),
        )
        return mcp_tool_envelope(RiderRelease(
            host_id=arguments['host_id'], rider_id=arguments['rider_id'], released=released, host=host,
        ).model_dump(mode='json'))

    def stamp(self, arguments: dict[str, Any]) -> dict[str, Any]:
        return mcp_tool_envelope(RiderStamp(
            host_id=arguments['host_id'], rider_id=arguments['rider_id'],
            stamped=arguments['rider_id'] in self.files,
        ).model_dump(mode='json'))


def no_rider_pass(_artifacts: TaskArtifacts) -> AgentResult:
    raise AssertionError('this scene scripted no rider pass')


@dataclass
class RiderPlanScene:
    wf: TaskWorkflow
    artifacts: TaskArtifacts
    scheduler: FakeScheduler
    events: EventStore
    invoke: AsyncMock
    config: OrchestratorConfig
    briefing: MagicMock
    carries: HostCarries

    def rows(self, event_type: EventType) -> list[dict[str, Any]]:
        return self.events.fetch_events_by_type(event_type)

    def offered(self) -> list[dict[str, Any]]:
        return [row['data'] for row in self.rows(EventType.rider_offered)]

    def skipped(self) -> list[dict[str, Any]]:
        return [row['data'] for row in self.rows(EventType.rider_offers_skipped)]

    def events_of(self, event_type: EventType) -> list[dict[str, Any]]:
        return [row['data'] for row in self.rows(event_type)]

    def plan(self) -> dict[str, Any]:
        return self.artifacts.read_plan()

    def apply_calls(self) -> list[dict[str, Any]]:
        return [arguments for name, arguments in self.scheduler.dispatch_tool_calls if name == 'apply_rider_verdicts']

    def carry_calls(self, *tools: str) -> list[tuple[str, dict[str, Any]]]:
        """The store calls about this host's carries, in order and without their project root; only *tools* when given."""
        return [
            (name, {key: value for key, value in arguments.items() if key != 'project_root'})
            for name, arguments in self.scheduler.dispatch_tool_calls if name in (tools or CARRY_TOOLS)
        ]

    def stage_stamped_plan(self, **changes: Any) -> None:
        """A prior session's confirmed, stamped plan whose files exist: the Lever-B skip applies. *changes* replace top-level keys."""
        stamped_at = (datetime.now(UTC) - timedelta(hours=1)).isoformat()
        for path in (A, B):
            full = self.artifacts.worktree / path
            full.parent.mkdir(parents=True, exist_ok=True)
            full.write_text('# stub\n')
        self.artifacts.artifact_path('plan.json').write_text(json.dumps(plan_body(
            _session_id='prior-session', _created_at=stamped_at, _finalized_at=stamped_at,
            _schema_version=PLAN_SCHEMA_VERSION, **{PLAN_BASE_COMMIT_KEY: 'oldbase'},
        ) | changes))


def make_scene(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    *,
    riders: RidersConfig | None = None,
    priority: str = 'high',
    prd_host: bool = False,
    reply: Reply = reply_for_mode,
    rider_pass: RiderPass = no_rider_pass,
    lock_depth: int = LOCK_DEPTH,
    revalidation_skip_enabled: bool = False,
    dispatched_files: tuple[str, ...] = (A, B),
    resume_session_id: dict[str, Any] | None = None,
) -> RiderPlanScene:
    """A host dispatched holding *dispatched_files*' keys, whose architect plans files A and B; a PRD task when *prd_host*.

    *resume_session_id* is the session sidecar crash recovery hands the workflow.
    """
    pool = pool_rows(priority, prd_host=prd_host)
    config = OrchestratorConfig(
        project_root=tmp_path / 'proj',
        lock_depth=lock_depth,
        git=GitConfig(main_branch='main'),
        riders=riders if riders is not None else RidersConfig(enabled=True),
        revalidation_skip_enabled=revalidation_skip_enabled,
        plan_text_fp_gate_enabled=False,
    )
    assignment = MagicMock()
    assignment.task_id = str(HOST)
    assignment.task = copy.deepcopy(pool[str(HOST)])
    assignment.modules = derive_modules(list(dispatched_files), lock_depth)

    scheduler = FakeScheduler()
    scheduler.lock_depth = lock_depth
    scheduler.task_data.update(copy.deepcopy(pool))
    carries = HostCarries()
    scheduler.dispatch_tool_replies.update({
        'apply_rider_verdicts': over_the_wire(reply),
        'find_tasks_by_metadata': carries.lookup,
        'release_rider': carries.release,
        'stamp_rider_deliverability': carries.stamp,
    })

    git_ops = MagicMock()
    git_ops.get_main_sha = AsyncMock(return_value='currentmain')
    git_ops.is_ancestor = AsyncMock(return_value=True)
    git_ops.is_ancestor_checked = AsyncMock(return_value=True)
    git_ops.get_changed_files = AsyncMock(return_value=[])
    git_ops.get_commit_subjects = AsyncMock(return_value=[])
    git_ops.get_rebase_distance = AsyncMock(return_value=0)

    escalation_queue = MagicMock()
    escalation_queue.get_by_task = MagicMock(return_value=[])

    briefing = MagicMock()
    briefing.build_architect_prompt = AsyncMock(return_value='ARCHITECT PROMPT')
    briefing.build_revalidation_prompt = AsyncMock(return_value='REVALIDATION PROMPT')
    briefing.build_plan_completion_prompt = AsyncMock(return_value='COMPLETION PROMPT')
    briefing.build_rider_offer_prompt = AsyncMock(return_value='RIDER OFFER PROMPT')

    events = EventStore(tmp_path / 'events.db', 'run-1')
    wf = TaskWorkflow(
        assignment=assignment, config=config, git_ops=git_ops, scheduler=scheduler,
        briefing=briefing, mcp=MagicMock(), escalation_queue=escalation_queue, event_store=events, run_id='run-1',
        resume_session_id=resume_session_id,
    )
    worktree = tmp_path / 'wt'
    worktree.mkdir(parents=True)
    artifacts = TaskArtifacts(worktree)
    artifacts.init(str(HOST), 'Host', 'd', base_commit='oldbase')
    wf.artifacts = artifacts
    wf.worktree = worktree
    wf._old_plan_base = 'oldbase'

    async def architect(_role, build_prompt, *_args, trigger: SessionTrigger, **_kwargs) -> AgentResult:
        await build_prompt()
        if trigger.site is SpawnSite.ARCHITECT_RIDER_PASS:
            return rider_pass(artifacts)
        artifacts.write_plan(plan_body(_finalized_at=CONFIRMED_AT))
        return ARCHITECT_SUCCESS

    invoke = AsyncMock(side_effect=architect)
    monkeypatch.setattr(wf, '_invoke', invoke)
    monkeypatch.setattr(wf, '_detect_committed_branch_work', AsyncMock(return_value=[]))
    monkeypatch.setattr(wf, '_mark_blocked', AsyncMock(return_value=WorkflowOutcome.BLOCKED))
    monkeypatch.setattr(wf, '_handle_no_plan_failure', AsyncMock(return_value=WorkflowOutcome.BLOCKED))
    monkeypatch.setattr(wf, '_write_decisions_to_memory', AsyncMock())
    return RiderPlanScene(
        wf=wf, artifacts=artifacts, scheduler=scheduler, events=events, invoke=invoke, config=config, briefing=briefing,
        carries=carries,
    )


async def put_on_a_branch(f: RiderPlanScene, repo: Path, touched: Sequence[str]) -> None:
    """Give the host a real branch in *repo*, off a ``main`` that has every scene file, whose one commit rewrites *touched*."""
    seed_repo(repo, RepoSeed(files=tuple((path, '# on main\n') for path in (A, B, C, D)), message='Initial'))
    for path in touched:
        (repo / path).write_text('# touched\n')
    for command in (['checkout', '-q', '-b', f'task/{HOST}'], ['add', '-A'], ['commit', '-q', '-m', 'work']):
        rc, _out, err = await run(['git', *command], cwd=repo)
        assert rc == 0, err
    f.wf.worktree = f.wf.git_ops.project_root = repo
    f.wf.git_ops.own_delta_cut = AsyncMock(return_value=None)
    f.wf.git_ops.get_files_touched_in_branch = _make_git_ops(repo).get_files_touched_in_branch


async def planned(f: RiderPlanScene) -> WorkflowOutcome:
    """One PLAN phase of the host."""
    return await f.wf._plan()


async def _executed() -> WorkflowOutcome:
    return WorkflowOutcome.DONE


async def reviewed(
    f: RiderPlanScene, monkeypatch: pytest.MonkeyPatch, *,
    execute: Callable[[], Awaitable[WorkflowOutcome]] = _executed,
    reviews: Sequence[ReviewAggregation] = (CLEAN_REVIEW,),
) -> WorkflowOutcome:
    """The host's loop over the plan on disk, from *execute* and a VERIFY that succeeds at once, to the last of *reviews*."""
    f.wf.plan = f.artifacts.stamp_plan_provenance(f.wf.session_id).to_json()
    f.wf.git_ops.get_head_tree_hash = AsyncMock(return_value='tree')
    monkeypatch.setattr(f.wf, '_execute_iterations', execute)
    monkeypatch.setattr(f.wf, '_verify_debugfix_loop', AsyncMock(return_value=WorkflowOutcome.DONE))
    monkeypatch.setattr(f.wf, '_review', AsyncMock(side_effect=reviews))
    monkeypatch.setattr(f.wf, '_write_suggestions_to_memory', AsyncMock())
    return await f.wf._execute_verify_review_loop()


async def submitted(f: RiderPlanScene) -> WorkflowOutcome:
    """The host's branch handed to the merge queue, from its plan-files gate on."""
    f.wf.state = WorkflowState.MERGE
    f.wf.plan = f.plan()
    f.wf.merge_queue = MagicMock()
    f.wf._base_commit = 'oldbase'  # the gate runs only for a branch with a recorded base
    return await f.wf._submit_to_merge_queue(str(HOST))


def offer_row(rider: int, rank: int, *, mode: str = 'observe') -> dict[str, Any]:
    return {'host': HOST, 'rider': rider, 'rank': rank, 'relation': 'none', 'mode': mode}
