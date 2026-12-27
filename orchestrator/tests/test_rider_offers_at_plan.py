"""Rider offers at the plan boundary: ``TaskWorkflow._plan`` in observe mode (plans/followup-riders-prd.md §4.1).

``_plan`` is driven with the architect dispatch seam (``_invoke``) scripted to write a confirmed
plan, over a ``FakeScheduler`` holding the host, the holder and the held pool, and a real
``EventStore``. Keys are compared at lock depth 12, where a key is the whole file path. Sketch
rows 1 and 21 of the PRD.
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
from orchestrator.branch_growth import GrowthFiring
from orchestrator.config import GitConfig, OrchestratorConfig, RidersConfig
from orchestrator.event_store import EventStore, EventType
from orchestrator.module_charter import derive_modules
from orchestrator.scheduler import BlastRadiusResult, TaskStoreUnreadable
from orchestrator.workflow import TaskWorkflow, WorkflowOutcome

pytestmark = pytest.mark.medium

LOCK_DEPTH = 12
HOST = 8500
HOLDER = 900
R1, R2, R3, R4 = 8601, 8602, 8603, 8604
A = 'pkg/src/pkg/a.py'
B = 'pkg/src/pkg/b.py'
C = 'pkg/src/pkg/c.py'
_HELD_AT = '2026-12-20T10:00:00+00:00'
_CONFIRMED_AT = '2026-12-22T09:00:00+00:00'
_ARCHITECT_SUCCESS = AgentResult(success=True, output='done', cost_usd=1.0, duration_ms=1000, turns=3)
_GROWTH = GrowthFiring(branch_commits=25, reviewed_at_commits=0, threshold=20)

Reply = dict[str, Any] | Callable[[dict[str, Any]], dict[str, Any]]


def _held(task_id: int, files: list[str]) -> dict[str, Any]:
    """A pending low follow-up parked behind the holder: its record and the holder edge."""
    return {
        'id': str(task_id),
        'title': f'Follow-up {task_id}',
        'status': 'pending',
        'priority': 'low',
        'dependencies': [HOLDER],
        'metadata': {'files': files, 'followup_hold': {'holder': HOLDER, 'held_at': _HELD_AT}},
    }


def _host(priority: str, *, prd: bool) -> dict[str, Any]:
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


def _pool(priority: str, *, prd_host: bool) -> dict[str, dict[str, Any]]:
    rows = [
        _host(priority, prd=prd_host),
        {
            'id': str(HOLDER), 'title': 'Follow-up holder', 'status': 'pending', 'priority': 'low',
            'dependencies': [],
            'metadata': {'followup_holder': {'project_id': 'dark_factory', 'minted_at': _HELD_AT}},
        },
        _held(R1, [A]),
        _held(R2, [A, B]),
        _held(R3, [A, C]),
        _held(R4, []),
    ]
    return {row['id']: row for row in rows}


def _plan_body(**lifecycle: Any) -> dict[str, Any]:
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


def _over_the_wire(reply: Reply) -> Callable[[dict[str, Any]], dict[str, Any]]:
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
class _Fixture:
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
        self.artifacts.artifact_path('plan.json').write_text(json.dumps(_plan_body(
            _session_id='prior-session', _created_at=stamped_at, _finalized_at=stamped_at,
            _schema_version=PLAN_SCHEMA_VERSION, **{PLAN_BASE_COMMIT_KEY: 'oldbase'},
        )))


def _make(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    *,
    riders: RidersConfig | None = None,
    priority: str = 'high',
    prd_host: bool = False,
    reply: Reply = offered_for_every_offer,
    revalidation_skip_enabled: bool = False,
    dispatched_files: tuple[str, ...] = (A, B),
) -> _Fixture:
    """A host dispatched holding *dispatched_files*' keys, whose architect plans files A and B; a PRD task when *prd_host*."""
    pool = _pool(priority, prd_host=prd_host)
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
    scheduler.dispatch_tool_replies['apply_rider_verdicts'] = _over_the_wire(reply)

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
        artifacts.write_plan(_plan_body(_finalized_at=_CONFIRMED_AT))
        return _ARCHITECT_SUCCESS

    invoke = AsyncMock(side_effect=architect)
    monkeypatch.setattr(wf, '_invoke', invoke)
    monkeypatch.setattr(wf, '_detect_committed_branch_work', AsyncMock(return_value=[]))
    monkeypatch.setattr(wf, '_mark_blocked', AsyncMock(return_value=WorkflowOutcome.BLOCKED))
    monkeypatch.setattr(wf, '_handle_no_plan_failure', AsyncMock(return_value=WorkflowOutcome.BLOCKED))
    monkeypatch.setattr(wf, '_write_decisions_to_memory', AsyncMock())
    return _Fixture(wf=wf, artifacts=artifacts, scheduler=scheduler, events=events, invoke=invoke, config=config)


def _offer_row(rider: int, rank: int) -> dict[str, Any]:
    return {'host': HOST, 'rider': rider, 'rank': rank, 'relation': 'none', 'mode': 'observe'}


@pytest.mark.asyncio
class TestOffersAtThePlanBoundary:
    async def test_sketch_row_1_offers_the_riders_inside_the_host_keys(self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
        f = _make(tmp_path, monkeypatch)

        assert await f.wf._plan() is WorkflowOutcome.PLANNED

        assert f.offered() == [_offer_row(R1, 1), _offer_row(R2, 2)]
        assert {row['phase'] for row in f.rows(EventType.rider_offered)} == {'plan'}
        assert {row['task_id'] for row in f.rows(EventType.rider_offered)} == {str(HOST)}
        assert f.apply_calls() == [{
            'project_root': str(f.config.project_root),
            'host_id': HOST,
            'offers': [{'rider_id': R1, 'rank': 1}, {'rider_id': R2, 'rank': 2}],
            'mode': 'observe',
        }]
        assert f.skipped() == []
        assert f.invoke.await_count == 1

    async def test_the_pool_is_read_pending_only(self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
        f = _make(tmp_path, monkeypatch)

        await f.wf._plan()

        assert f.scheduler.read_tasks_calls == [['pending']]

    async def test_riders_disabled_reads_nothing_and_records_nothing(self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
        f = _make(tmp_path, monkeypatch, riders=RidersConfig(enabled=False))

        assert await f.wf._plan() is WorkflowOutcome.PLANNED

        assert f.scheduler.read_tasks_calls == []
        assert f.apply_calls() == []
        assert f.offered() == []
        assert f.skipped() == []

    async def test_row_21_an_unreadable_pool_is_a_typed_skip_and_the_plan_stands(self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
        f = _make(tmp_path, monkeypatch)
        f.scheduler.read_tasks_error = TaskStoreUnreadable(['pending'])

        assert await f.wf._plan() is WorkflowOutcome.PLANNED

        skipped = f.skipped()
        assert [(row['host'], row['reason']) for row in skipped] == [(HOST, 'pool_unreadable')]
        assert 'could not be read' in skipped[0]['error']
        assert f.apply_calls() == []
        assert f.offered() == []

    async def test_a_selector_fault_is_a_typed_skip_and_the_plan_stands(self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
        # A PRD host with subset survivors, and a pending medium task: the one host and the one
        # kind of row the selector asks lock keys for, to decide coverage.
        f = _make(tmp_path, monkeypatch, prd_host=True)
        f.scheduler.task_data['8700'] = {
            'id': '8700', 'title': 'Another host', 'status': 'pending', 'priority': 'medium',
            'dependencies': [], 'metadata': {'files': [C]},
        }

        def exploding(_row: object) -> list[str]:
            raise RuntimeError('lock keys exploded')

        monkeypatch.setattr(f.scheduler, 'lock_keys_for', exploding)

        assert await f.wf._plan() is WorkflowOutcome.PLANNED

        assert [(row['host'], row['reason']) for row in f.skipped()] == [(HOST, 'selection_failed')]
        assert f.apply_calls() == []
        assert f.offered() == []

    async def test_an_error_reply_from_the_verb_records_no_offer(self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
        f = _make(tmp_path, monkeypatch, reply={'error': 'store is down', 'error_type': 'TaskmasterError'})

        assert await f.wf._plan() is WorkflowOutcome.PLANNED

        assert len(f.apply_calls()) == 1
        skipped = f.skipped()
        assert [(row['host'], row['reason']) for row in skipped] == [(HOST, 'ledger_write_failed')]
        assert 'store is down' in skipped[0]['error']
        assert f.offered() == []

    async def test_a_raising_verb_records_no_offer(self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
        def raising(_arguments: dict[str, Any]) -> dict[str, Any]:
            raise ConnectionError('fused-memory unreachable')

        f = _make(tmp_path, monkeypatch, reply=raising)

        assert await f.wf._plan() is WorkflowOutcome.PLANNED

        assert [(row['host'], row['reason']) for row in f.skipped()] == [(HOST, 'ledger_write_failed')]
        assert f.offered() == []

    async def test_a_skipped_outcome_records_no_row_for_that_rider(self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
        def r2_not_found(arguments: dict[str, Any]) -> dict[str, Any]:
            return {
                'host_id': arguments['host_id'],
                'outcomes': [
                    {'rider_id': R1, 'applied': 'offered', 'reason': None},
                    {'rider_id': R2, 'applied': 'skipped', 'reason': 'not_found'},
                ],
            }

        f = _make(tmp_path, monkeypatch, reply=r2_not_found)

        assert await f.wf._plan() is WorkflowOutcome.PLANNED

        assert f.offered() == [_offer_row(R1, 1)]
        assert f.skipped() == []

    async def test_a_plan_scope_lock_conflict_requeues_without_offers(self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
        f = _make(tmp_path, monkeypatch, dispatched_files=(A,))
        f.scheduler.blast_radius_result = BlastRadiusResult(applied=False)

        assert await f.wf._plan() is WorkflowOutcome.REQUEUED

        assert f.scheduler.read_tasks_calls == []
        assert f.apply_calls() == []
        assert f.offered() == []
        assert f.skipped() == []

    async def test_a_prd_host_no_pending_host_covers_is_offered_the_riders(self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
        f = _make(tmp_path, monkeypatch, prd_host=True)

        assert await f.wf._plan() is WorkflowOutcome.PLANNED

        assert f.offered() == [_offer_row(R1, 1), _offer_row(R2, 2)]

    async def test_an_excluded_prd_host_reads_no_pool_and_records_nothing(self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
        f = _make(tmp_path, monkeypatch, prd_host=True, riders=RidersConfig(enabled=True, exclude_prd_hosts=True))

        assert await f.wf._plan() is WorkflowOutcome.PLANNED

        assert f.scheduler.read_tasks_calls == []
        assert f.apply_calls() == []
        assert f.offered() == []
        assert f.skipped() == []

    async def test_a_reply_outside_the_outcome_model_is_a_write_failure(self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
        def carried(arguments: dict[str, Any]) -> dict[str, Any]:
            return {
                'host_id': arguments['host_id'],
                'outcomes': [{'rider_id': R1, 'applied': 'carried', 'reason': None}],
            }

        f = _make(tmp_path, monkeypatch, reply=carried)

        assert await f.wf._plan() is WorkflowOutcome.PLANNED

        assert [(row['host'], row['reason']) for row in f.skipped()] == [(HOST, 'ledger_write_failed')]
        assert f.offered() == []

    async def test_a_low_priority_host_is_offered_nothing(self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
        f = _make(tmp_path, monkeypatch, priority='low')

        assert await f.wf._plan() is WorkflowOutcome.PLANNED

        assert f.scheduler.read_tasks_calls == []
        assert f.apply_calls() == []
        assert f.offered() == []
        assert f.skipped() == []


@pytest.mark.asyncio
class TestOffersAtTheRevalidationSkip:
    """The Lever-B exit: a re-dispatch over an existing plan is offered again, with no architect pass."""

    async def test_the_skip_exit_records_offers(self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
        f = _make(tmp_path, monkeypatch, revalidation_skip_enabled=True)
        f.stage_stamped_plan()

        assert await f.wf._plan() is WorkflowOutcome.PLANNED

        assert f.invoke.await_count == 0
        assert [row['data']['reason'] for row in f.rows(EventType.phase_skipped)] == ['revalidation_skipped_no_overlap']
        assert f.offered() == [_offer_row(R1, 1), _offer_row(R2, 2)]
        assert len(f.apply_calls()) == 1

    async def test_a_refused_widen_on_the_skip_requeues_without_offers(self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
        f = _make(tmp_path, monkeypatch, revalidation_skip_enabled=True, dispatched_files=(A,))
        f.stage_stamped_plan()
        f.scheduler.blast_radius_result = BlastRadiusResult(applied=False)

        assert await f.wf._plan() is WorkflowOutcome.REQUEUED

        assert f.invoke.await_count == 0
        assert f.scheduler.read_tasks_calls == []
        assert f.offered() == []
        assert f.skipped() == []


@pytest.mark.asyncio
@pytest.mark.defect('review:8438:7ad691738267')
class TestNoOffersAtAGrowthRevalidation:
    """A growth revalidation (task 5732) runs at an EXECUTE iteration head, past the plan boundary, so it offers nothing."""

    async def test_the_dispatchs_own_offers_are_not_repeated(self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
        f = _make(tmp_path, monkeypatch)

        assert await f.wf._plan() is WorkflowOutcome.PLANNED
        assert await f.wf._revalidate_on_branch_growth(_GROWTH) is None

        assert f.invoke.await_count == 2
        assert [row['data']['trigger'] for row in f.rows(EventType.plan_revalidated)] == ['growth']
        assert f.scheduler.read_tasks_calls == [['pending']]
        assert len(f.apply_calls()) == 1
        assert f.offered() == [_offer_row(R1, 1), _offer_row(R2, 2)]
        assert f.skipped() == []

    async def test_a_host_whose_plan_phase_made_no_offers_gets_none(self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
        """A single-session or adopted-plan host reaches the growth pass this way (sketch row 20)."""
        f = _make(tmp_path, monkeypatch)
        f.stage_stamped_plan()

        assert await f.wf._revalidate_on_branch_growth(_GROWTH) is None

        assert [row['data']['trigger'] for row in f.rows(EventType.plan_revalidated)] == ['growth']
        assert f.scheduler.read_tasks_calls == []
        assert f.apply_calls() == []
        assert f.offered() == []
        assert f.skipped() == []
