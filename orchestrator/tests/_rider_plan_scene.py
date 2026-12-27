"""The plan-boundary scene the rider suites share: a host, its holder and a held pool, under ``TaskWorkflow._plan``.

``_plan`` is driven with the architect dispatch seam (``_invoke``) scripted to write a confirmed
plan, over a ``FakeScheduler`` holding the host, the holder and the held pool, and a real
``EventStore``. Keys are compared at lock depth 12, where a key is the whole file path.
"""

from __future__ import annotations

import copy
import json
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock, MagicMock

import pytest
from _orch_helpers import mcp_tool_envelope
from _workflow_helpers import FakeScheduler
from shared.cli_result import AgentResult

from orchestrator.artifacts import PLAN_BASE_COMMIT_KEY, PLAN_SCHEMA_VERSION, TaskArtifacts
from orchestrator.config import GitConfig, OrchestratorConfig, RidersConfig
from orchestrator.event_store import EventStore, EventType
from orchestrator.module_charter import derive_modules
from orchestrator.workflow import TaskWorkflow, WorkflowOutcome

LOCK_DEPTH = 12
HOST = 8500
HOLDER = 900
R1, R2, R3, R4 = 8601, 8602, 8603, 8604
A = 'pkg/src/pkg/a.py'
B = 'pkg/src/pkg/b.py'
C = 'pkg/src/pkg/c.py'
HELD_AT = '2026-12-20T10:00:00+00:00'
CONFIRMED_AT = '2026-12-22T09:00:00+00:00'
ARCHITECT_SUCCESS = AgentResult(success=True, output='done', cost_usd=1.0, duration_ms=1000, turns=3)

Reply = dict[str, Any] | Callable[[dict[str, Any]], dict[str, Any]]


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


def offered_for_every_offer(arguments: dict[str, Any]) -> dict[str, Any]:
    """The verb's reply recording every offer it was sent."""
    return {
        'host_id': arguments['host_id'],
        'outcomes': [
            {'rider_id': offer['rider_id'], 'applied': 'offered', 'reason': None}
            for offer in arguments['offers']
        ],
    }


@dataclass
class RiderPlanScene:
    wf: TaskWorkflow
    artifacts: TaskArtifacts
    scheduler: FakeScheduler
    events: EventStore
    invoke: AsyncMock
    config: OrchestratorConfig

    def rows(self, event_type: EventType) -> list[dict[str, Any]]:
        return self.events.fetch_events_by_type(event_type)

    def offered(self) -> list[dict[str, Any]]:
        return [row['data'] for row in self.rows(EventType.rider_offered)]

    def skipped(self) -> list[dict[str, Any]]:
        return [row['data'] for row in self.rows(EventType.rider_offers_skipped)]

    def apply_calls(self) -> list[dict[str, Any]]:
        return [arguments for name, arguments in self.scheduler.dispatch_tool_calls if name == 'apply_rider_verdicts']

    def stage_stamped_plan(self) -> None:
        """A prior session's confirmed, stamped plan whose files exist: the Lever-B skip applies."""
        stamped_at = (datetime.now(UTC) - timedelta(hours=1)).isoformat()
        for path in (A, B):
            full = self.artifacts.worktree / path
            full.parent.mkdir(parents=True, exist_ok=True)
            full.write_text('# stub\n')
        self.artifacts.artifact_path('plan.json').write_text(json.dumps(plan_body(
            _session_id='prior-session', _created_at=stamped_at, _finalized_at=stamped_at,
            _schema_version=PLAN_SCHEMA_VERSION, **{PLAN_BASE_COMMIT_KEY: 'oldbase'},
        )))


def make_scene(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    *,
    riders: RidersConfig | None = None,
    priority: str = 'high',
    prd_host: bool = False,
    reply: Reply = offered_for_every_offer,
    revalidation_skip_enabled: bool = False,
    dispatched_files: tuple[str, ...] = (A, B),
) -> RiderPlanScene:
    """A host dispatched holding *dispatched_files*' keys, whose architect plans files A and B; a PRD task when *prd_host*."""
    pool = pool_rows(priority, prd_host=prd_host)
    config = OrchestratorConfig(
        project_root=tmp_path / 'proj',
        lock_depth=LOCK_DEPTH,
        git=GitConfig(main_branch='main'),
        riders=riders if riders is not None else RidersConfig(enabled=True),
        revalidation_skip_enabled=revalidation_skip_enabled,
        plan_text_fp_gate_enabled=False,
    )
    assignment = MagicMock()
    assignment.task_id = str(HOST)
    assignment.task = copy.deepcopy(pool[str(HOST)])
    assignment.modules = derive_modules(list(dispatched_files), LOCK_DEPTH)

    scheduler = FakeScheduler()
    scheduler.lock_depth = LOCK_DEPTH
    scheduler.task_data.update(copy.deepcopy(pool))
    scheduler.dispatch_tool_replies['apply_rider_verdicts'] = over_the_wire(reply)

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

    events = EventStore(tmp_path / 'events.db', 'run-1')
    wf = TaskWorkflow(
        assignment=assignment, config=config, git_ops=git_ops, scheduler=scheduler,
        briefing=briefing, mcp=MagicMock(), escalation_queue=escalation_queue, event_store=events,
    )
    worktree = tmp_path / 'wt'
    worktree.mkdir(parents=True)
    artifacts = TaskArtifacts(worktree)
    artifacts.init(str(HOST), 'Host', 'd', base_commit='oldbase')
    wf.artifacts = artifacts
    wf.worktree = worktree
    wf._old_plan_base = 'oldbase'

    async def architect(_role, build_prompt, *_args, **_kwargs) -> AgentResult:
        await build_prompt()
        artifacts.write_plan(plan_body(_finalized_at=CONFIRMED_AT))
        return ARCHITECT_SUCCESS

    invoke = AsyncMock(side_effect=architect)
    monkeypatch.setattr(wf, '_invoke', invoke)
    monkeypatch.setattr(wf, '_detect_committed_branch_work', AsyncMock(return_value=[]))
    monkeypatch.setattr(wf, '_mark_blocked', AsyncMock(return_value=WorkflowOutcome.BLOCKED))
    monkeypatch.setattr(wf, '_handle_no_plan_failure', AsyncMock(return_value=WorkflowOutcome.BLOCKED))
    monkeypatch.setattr(wf, '_write_decisions_to_memory', AsyncMock())
    return RiderPlanScene(wf=wf, artifacts=artifacts, scheduler=scheduler, events=events, invoke=invoke, config=config)


def offer_row(rider: int, rank: int) -> dict[str, Any]:
    return {'host': HOST, 'rider': rider, 'rank': rank, 'relation': 'none', 'mode': 'observe'}
