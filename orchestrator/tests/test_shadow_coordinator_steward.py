"""The steward shadow shape end to end through the coordinator (task 5820's signal).

REAL: ``ShadowCoordinator``, ``StewardShadowRunner`` and ``run_steward_l0``,
over real RunStore/EventStore on one tmp runs.db and production's real
``EscalationQueue`` in tmp. FAKED: the eval worktree operations
(``FakeWorkspace``), the agent subprocess (``FakeStewardAgent``, which records
its tool calls through the recording server's own writer), verify, and the
HEAD reads.
"""

from __future__ import annotations

import asyncio
import functools
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock

import pytest
import pytest_asyncio
from _orch_helpers import wait_responsive
from _poll_responsive import poll_responsive
from _shadow_coordinator_doubles import (
    INCUMBENTS,
    PROJECT_ID,
    CoordinatorRig,
    build_coordinator,
    metered_native_config,
    shadow_config,
)
from _steward_shadow_doubles import (
    LINEAGE_ID,
    TASK_ID,
    BriefingFactory,
    FakeStewardAgent,
    FakeWorkspace,
    agent_result,
    steward_l0,
)
from escalation.queue import Escalation, EscalationQueue
from shared.cost_store import CostStore

from orchestrator.config import OrchestratorConfig, SandboxConfig
from orchestrator.evals.configs import EvalConfig
from orchestrator.evals.steward_shadow import run_steward_l0
from orchestrator.evals.steward_shadow_runner import StewardShadowRunner
from orchestrator.event_store import EventType
from orchestrator.mcp.escalation_recorder import RecorderNeverServed
from orchestrator.run_store import ShadowCell, ShadowCellQuery
from orchestrator.shadow_eval import StewardShapeDeps
from orchestrator.shadow_run_contract import CellRequest, CellRunOutcome, runner_raised_reason
from orchestrator.shadow_steward import load_steward_result, steward_arm_config
from orchestrator.shadow_types import (
    ReferenceKind,
    ShadowCellState,
    ShadowShape,
    ShadowStormCause,
    ShadowSubject,
    StewardAction,
)
from orchestrator.steward_session_mode import StewardSessionMode
from orchestrator.workflow_types import (
    StewardL0,
    StewardReescalatedL1,
    StewardResolved,
)

pytestmark = pytest.mark.asyncio

_S = ShadowCellState
_PRODUCTION_HEAD = 'c' * 40
_LANDED_SHA = 'd' * 40


class _Head:
    """A HEAD read: answers ``sha`` for every worktree, recording each read."""

    def __init__(self, sha: str | None) -> None:
        self.sha = sha
        self.read: list[Path] = []

    async def __call__(self, worktree: Path) -> str | None:
        self.read.append(worktree)
        return self.sha


class _ArmConfig:
    """The steward deps' arm_config: production's claude steward named by its arm, unless overridden."""

    def __init__(self) -> None:
        self.by_arm = True
        self.answer: EvalConfig | None = None
        self.asked: list[StewardSessionMode] = []

    def override(self, answer: EvalConfig | None) -> None:
        self.by_arm = False
        self.answer = answer

    def __call__(self, arm: StewardSessionMode, task: Any) -> EvalConfig | None:
        self.asked.append(arm)
        if not self.by_arm:
            return self.answer
        return steward_arm_config(arm, model='opus', effort='high', max_turns=100)


class _RecordingCosts:
    """A cost store that records every production-cost read for the ratio guard."""

    def __init__(self) -> None:
        self.reads: list[tuple[str, list[str]]] = []

    async def tasks_invocation_cost(self, project_id: str, task_ids: list[str]) -> float:
        self.reads.append((project_id, list(task_ids)))
        return 1.0


@dataclass
class _StewardRig:
    tmp_path: Path
    coord: CoordinatorRig
    queue: EscalationQueue
    agent: FakeStewardAgent
    workspace: FakeWorkspace
    production_head: _Head
    arm_config: _ArmConfig
    runner: StewardShadowRunner
    lineages: _LineageSpy
    briefings: BriefingFactory
    isolation_reads: list[bool] = field(default_factory=list)

    @property
    def production_worktree(self) -> Path:
        return self.tmp_path / 'production-worktree'

    def file_l0(self) -> Escalation:
        escalation = Escalation(
            id=self.queue.make_id(TASK_ID),
            task_id=TASK_ID,
            agent_role='implementer',
            severity='blocking',
            category='design_concern',
            summary='the implementer needs a ruling',
        )
        self.queue.submit(escalation)
        return escalation

    def l0(self, escalation: Escalation, *, production_mode: StewardSessionMode) -> StewardL0:
        return steward_l0(
            escalation.id, worktree=self.production_worktree, production_mode=production_mode,
        )

    async def handle(
        self, escalation: Escalation, *, production_mode: StewardSessionMode = 'fresh_per_l0',
    ) -> None:
        self.coord.coordinator.notify_steward_l0(self.l0(escalation, production_mode=production_mode))
        await self.coord.coordinator.join()

    def cells(self) -> list[ShadowCell]:
        return self.coord.store.find_shadow_cells(ShadowCellQuery(project_id=PROJECT_ID))

    def cell_of(self, escalation: Escalation) -> ShadowCell:
        cells = [cell for cell in self.cells() if cell.escalation_id == escalation.id]
        assert len(cells) == 1, cells
        return cells[0]

    def skips(self) -> list[dict]:
        return [event['data'] for event in self.coord.events_of(EventType.shadow_cell_skipped)]

    def queue_files(self) -> dict[Path, bytes]:
        return {path: path.read_bytes() for path in sorted(self.queue.queue_dir.rglob('*.json'))}


class _LineageSpy:
    """The real steward runner at both of the coordinator's seams: its ShadowRunner and the steward
    deps' lineage lifecycle. ``joined`` lists the escalation of each cell whose drive has called
    ``prepare``, so that cell is on its lineage; ``ended`` is set once an ``end_lineage`` has returned."""

    def __init__(self, runner: StewardShadowRunner) -> None:
        self._runner = runner
        self.joined: list[str | None] = []
        self.ended = asyncio.Event()

    async def prepare(self, request: CellRequest) -> Path:
        self.joined.append(request.cell.escalation_id)
        return await self._runner.prepare(request)

    async def run(self, request: CellRequest, worktree: Path) -> CellRunOutcome:
        return await self._runner.run(request, worktree)

    async def release(self, request: CellRequest, worktree: Path) -> None:
        await self._runner.release(request, worktree)

    async def end_lineage(self, lineage_id: str) -> None:
        await self._runner.end_lineage(lineage_id)
        self.ended.set()

    async def reclaim_orphans(self) -> None:
        await self._runner.reclaim_orphans()

    async def aclose(self) -> None:
        await self._runner.aclose()


def _base(tmp_path: Path) -> OrchestratorConfig:
    return OrchestratorConfig(
        project_root=tmp_path, sandbox=SandboxConfig(enabled=True, backend='landlock'),
    )


def _build(
    tmp_path: Path,
    costs: Any,
    *,
    shapes: list[ShadowShape] | None = None,
    with_steward: bool = True,
    production_head: str | None = _PRODUCTION_HEAD,
    **config: Any,
) -> _StewardRig:
    queue = EscalationQueue(tmp_path / 'escalations')
    agent = FakeStewardAgent(default=agent_result(session_id='s1'))
    workspace = FakeWorkspace(tmp_path / 'eval-worktrees')
    briefings = BriefingFactory()
    shadow_head = _Head(_PRODUCTION_HEAD)
    runner = StewardShadowRunner(
        _base(tmp_path),
        usage_gate=None,
        results_dir=tmp_path / 'results',
        workspace=workspace,
        run_l0=functools.partial(
            run_steward_l0,
            invoke_fn=agent,
            verify=AsyncMock(side_effect=AssertionError('nothing was committed, so no verify')),
            read_head=shadow_head,
            briefing_factory=briefings,
        ),
    )
    head = _Head(production_head)
    arm_config = _ArmConfig()
    isolation_reads: list[bool] = []

    def isolation() -> bool:
        isolation_reads.append(True)
        return True

    lineages = _LineageSpy(runner)
    deps = StewardShapeDeps(
        runner=lineages, read_head=head, read_escalation=queue.get, arm_config=arm_config,
    )
    coord = build_coordinator(
        tmp_path,
        costs,
        config=shadow_config(shapes=shapes or [ShadowShape.STEWARD], sample_rate=1.0, **config),
        runner=lineages,
        isolation_probe=isolation,
        steward=deps if with_steward else None,
    )
    return _StewardRig(
        tmp_path=tmp_path,
        coord=coord,
        queue=queue,
        agent=agent,
        workspace=workspace,
        production_head=head,
        arm_config=arm_config,
        runner=runner,
        lineages=lineages,
        briefings=briefings,
        isolation_reads=isolation_reads,
    )


@pytest_asyncio.fixture
async def costs(tmp_path):
    async with CostStore(tmp_path / 'runs.db') as store:
        yield store


@pytest.fixture
def rig(tmp_path: Path, costs) -> _StewardRig:
    return _build(tmp_path, costs)


class TestPairing:
    async def test_production_fresh_pairs_each_l0_with_a_resume_cell_on_one_session(self, rig):
        first, second = rig.file_l0(), rig.file_l0()
        rig.agent.replies = [agent_result(session_id='s1'), agent_result(session_id='s2')]

        await rig.handle(first)

        cell = rig.cell_of(first)
        assert cell.state is _S.AWAITING_REFERENCE
        assert cell.shape is ShadowShape.STEWARD
        assert (cell.candidate, cell.incumbent) == ('resume', 'fresh_per_l0')
        assert cell.base_sha == _PRODUCTION_HEAD
        assert cell.configured_model == 'opus'
        assert rig.production_head.read == [rig.production_worktree]
        assert 'resume_session_id' not in rig.agent.invocations[0]

        await rig.handle(second)

        assert rig.cell_of(second).escalation_id == second.id
        assert rig.agent.invocations[1]['resume_session_id'] == 's1'
        assert rig.agent.invocations[0]['cwd'] == rig.agent.invocations[1]['cwd']

    async def test_production_resume_pairs_with_fresh_cells_briefed_by_the_handled_digest(self, rig):
        first, second = rig.file_l0(), rig.file_l0()
        rig.agent.calls = [('resolve_issue', {'escalation_id': first.id, 'action': 'resume',
                                              'resolution': 'ruled: keep going'})]

        await rig.handle(first, production_mode='resume')
        await rig.handle(second, production_mode='resume')

        cells = [rig.cell_of(first), rig.cell_of(second)]
        assert [(cell.candidate, cell.incumbent) for cell in cells] == [('fresh_per_l0', 'resume')] * 2
        assert all('resume_session_id' not in call for call in rig.agent.invocations)
        assert rig.agent.invocations[1]['prompt'] == f'INITIAL {second.id} handled=1'


class TestRecordingStub:
    async def test_the_shadow_resolve_is_recorded_while_production_queue_is_untouched(self, rig):
        l0 = rig.file_l0()
        before = rig.queue_files()
        rig.agent.calls = [('resolve_issue', {'escalation_id': l0.id, 'action': 'resume',
                                              'resolution': 'ruled: keep going'})]

        await rig.handle(l0)

        cell = rig.cell_of(l0)
        assert cell.result_path is not None
        assert load_steward_result(cell.result_path).action is StewardAction.RESOLVE
        record = rig.queue.get(l0.id)
        assert record is not None and record.status == 'pending'
        assert rig.queue_files() == before


class TestRecorderFailure:
    async def test_a_cell_whose_recorder_never_served_fails_rather_than_awaiting_a_reference(
        self, rig,
    ):
        rig.agent.recorder_serves = False
        l0 = rig.file_l0()

        await rig.handle(l0)

        cell = rig.cell_of(l0)
        assert cell.state is _S.FAILED
        assert cell.reason == runner_raised_reason(RecorderNeverServed('x'))
        assert cell.result_path is None


class TestSettle:
    async def test_a_cell_awaits_until_production_concludes_then_settles_resolved(self, rig):
        l0 = rig.file_l0()
        await rig.handle(l0)
        assert await rig.coord.coordinator.settle_observed() == []
        assert rig.cell_of(l0).state is _S.AWAITING_REFERENCE

        rig.queue.resolve(l0.id, 'production ruled')
        rig.coord.coordinator.notify_steward_concluded(LINEAGE_ID, l0.id, StewardResolved('ruled'))
        await rig.coord.coordinator.join()

        cell = rig.cell_of(l0)
        assert cell.state is _S.SETTLED
        assert cell.reference_kind is ReferenceKind.L0_RESOLVED
        settled = [event['data'] for event in rig.coord.events_of(EventType.shadow_cell_settled)]
        assert [(data['cell_id'], data['reference_kind']) for data in settled] == [
            (cell.cell_id, 'l0_resolved'),
        ]

    async def test_a_reescalation_settles_escalated(self, rig):
        l0 = rig.file_l0()
        await rig.handle(l0)

        rig.coord.coordinator.notify_steward_concluded(
            LINEAGE_ID, l0.id, StewardReescalatedL1(esc_id='esc-4242-99'),
        )
        await rig.coord.coordinator.join()

        assert rig.cell_of(l0).reference_kind is ReferenceKind.L0_ESCALATED

    async def test_a_conclusion_heard_while_the_cell_runs_is_applied_when_the_run_ends(self, rig):
        l0 = rig.file_l0()
        rig.agent.block = asyncio.Event()
        rig.coord.coordinator.notify_steward_l0(rig.l0(l0, production_mode='fresh_per_l0'))
        await wait_responsive(rig.agent.started.wait(), label='the shadow steward agent to start')

        rig.queue.resolve(
            l0.id, 'Auto-dismissed: re-escalated to level 1 — cap', dismiss=True, resolved_by='steward',
        )
        rig.coord.coordinator.notify_steward_concluded(
            LINEAGE_ID, l0.id, StewardReescalatedL1(esc_id='esc-4242-99'),
        )
        for _ in range(5):
            await asyncio.sleep(0)
        assert rig.cell_of(l0).state is _S.RUNNING

        rig.agent.block.set()
        await rig.coord.coordinator.join()

        cell = rig.cell_of(l0)
        assert cell.state is _S.SETTLED
        assert cell.reference_kind is ReferenceKind.L0_ESCALATED

    async def test_a_missed_notify_is_settled_by_the_sweep_from_the_record(self, rig):
        l0 = rig.file_l0()
        await rig.handle(l0)
        rig.queue.resolve(l0.id, 'production dismissed it', dismiss=True)

        settled = await rig.coord.coordinator.settle_observed()

        cell = rig.cell_of(l0)
        assert settled == [cell.cell_id]
        assert cell.reference_kind is ReferenceKind.L0_DISMISSED

    async def test_a_production_park_settles_escalated(self, rig):
        l0 = rig.file_l0()
        await rig.handle(l0)
        rig.queue.park(l0.id, 'needs a human ruling', resolved_by='steward')

        settled = await rig.coord.coordinator.settle_observed()

        cell = rig.cell_of(l0)
        assert settled == [cell.cell_id]
        assert cell.state is _S.SETTLED
        assert cell.reference_kind is ReferenceKind.L0_ESCALATED
        events = [event['data'] for event in rig.coord.events_of(EventType.shadow_cell_settled)]
        assert [(data['cell_id'], data['reference_kind']) for data in events] == [
            (cell.cell_id, 'l0_escalated'),
        ]

    async def test_a_park_while_the_cell_runs_settles_escalated_when_the_run_ends(self, rig):
        l0 = rig.file_l0()
        rig.agent.block = asyncio.Event()
        rig.coord.coordinator.notify_steward_l0(rig.l0(l0, production_mode='fresh_per_l0'))
        await wait_responsive(rig.agent.started.wait(), label='the shadow steward agent to start')

        rig.queue.park(l0.id, 'needs a human ruling', resolved_by='steward')
        rig.coord.coordinator.notify_steward_ended(LINEAGE_ID)

        rig.agent.block.set()
        await rig.coord.coordinator.join()

        cell = rig.cell_of(l0)
        assert cell.state is _S.SETTLED
        assert cell.reference_kind is ReferenceKind.L0_ESCALATED

    async def test_a_dismissal_is_never_settled_ahead_of_the_conclusion_published_with_it(self, rig):
        l0 = rig.file_l0()
        await rig.handle(l0)

        rig.queue.resolve(
            l0.id, 'Auto-dismissed: re-escalated to level 1 — cap', dismiss=True, resolved_by='steward',
        )
        rig.coord.coordinator.notify_steward_concluded(
            LINEAGE_ID, l0.id, StewardReescalatedL1(esc_id='esc-4242-99'),
        )
        await rig.coord.coordinator.settle_observed()
        await rig.coord.coordinator.join()

        cell = rig.cell_of(l0)
        assert cell.state is _S.SETTLED
        assert cell.reference_kind is ReferenceKind.L0_ESCALATED
        events = [event['data'] for event in rig.coord.events_of(EventType.shadow_cell_settled)]
        assert [data['cell_id'] for data in events] == [cell.cell_id]

    async def test_a_landing_never_settles_a_steward_cell(self, rig):
        l0 = rig.file_l0()
        await rig.handle(l0)
        payload = {
            'request_id': f'req-{TASK_ID}', 'task_id': TASK_ID, 'branch': f'task/{TASK_ID}',
            'state': 'done', 'merge_sha': _LANDED_SHA, 'superseded_by': None,
        }

        assert await rig.coord.coordinator.on_merge_finalized(payload) == []
        rig.coord.events.emit(EventType.merge_finalized, task_id=TASK_ID, phase='merge', data=payload)
        assert await rig.coord.coordinator.settle_observed() == []

        assert rig.cell_of(l0).state is _S.AWAITING_REFERENCE


class TestKeysAndGates:
    async def test_renotifying_an_l0_skips_already_open(self, rig):
        l0 = rig.file_l0()
        await rig.handle(l0)

        await rig.handle(l0)

        assert len(rig.cells()) == 1
        assert [skip['reason'] for skip in rig.skips()] == ['already_open']

    async def test_without_a_steward_deps_bundle_the_shape_is_disabled(self, tmp_path, costs):
        rig = _build(tmp_path, costs, with_steward=False)

        await rig.handle(rig.file_l0())

        assert rig.cells() == []
        assert [(skip['reason'], skip['shape']) for skip in rig.skips()] == [
            ('shape_disabled', 'steward'),
        ]

    @pytest.mark.parametrize('refusal', [
        pytest.param({'shapes': [ShadowShape.IMPLEMENTER]}, id='shape_unlisted'),
        pytest.param({'enabled': False}, id='shadow_eval_off'),
        pytest.param(
            {'shapes': [ShadowShape.IMPLEMENTER], 'with_steward': False}, id='shape_unlisted_without_deps',
        ),
        pytest.param({'enabled': False, 'with_steward': False}, id='shadow_eval_off_without_deps'),
    ])
    async def test_the_door_stays_silent_before_any_read_while_config_refuses_the_shape(
        self, tmp_path, costs, refusal,
    ):
        rig = _build(tmp_path, costs, **refusal)

        await rig.handle(rig.file_l0())

        assert rig.cells() == []
        assert rig.skips() == []
        assert rig.production_head.read == []
        assert rig.isolation_reads == []

    async def test_an_unreadable_production_head_skips_no_base_sha(self, tmp_path, costs):
        rig = _build(tmp_path, costs, production_head=None)

        await rig.handle(rig.file_l0())

        assert rig.cells() == []
        assert [skip['reason'] for skip in rig.skips()] == ['no_base_sha']

    async def test_an_unknown_arm_candidate_skips_unknown_candidate(self, rig):
        rig.arm_config.override(None)

        await rig.handle(rig.file_l0())

        assert rig.cells() == []
        assert [(skip['reason'], skip['candidate']) for skip in rig.skips()] == [
            ('unknown_candidate', 'resume'),
        ]

    async def test_a_candidate_of_a_role_the_shape_does_not_admit_opens_nothing(self, rig):
        rig.arm_config.override(metered_native_config())

        await rig.handle(rig.file_l0())

        assert rig.cells() == []
        assert rig.agent.invocations == []

    async def test_the_coordinator_needs_incumbents_only_for_phase_subject_shapes(self, rig):
        assert all(shape.subject is ShadowSubject.PHASE for shape in INCUMBENTS)
        assert ShadowShape.STEWARD not in INCUMBENTS


class TestStorm:
    async def test_a_settled_steward_cell_is_not_read_against_production_cost(self, tmp_path):
        costs = _RecordingCosts()
        rig = _build(tmp_path, costs)
        l0 = rig.file_l0()
        await rig.handle(l0)

        rig.coord.coordinator.notify_steward_concluded(
            LINEAGE_ID, l0.id, StewardReescalatedL1(esc_id='esc-4242-99'),
        )
        await rig.coord.coordinator.join()

        assert rig.cell_of(l0).state is _S.SETTLED
        assert costs.reads == []

    async def test_a_steward_cell_cost_counts_toward_the_daily_budget(self, tmp_path):
        costs = _RecordingCosts()
        rig = _build(tmp_path, costs, daily_budget_usd=0.5)

        await rig.handle(rig.file_l0())

        storm = rig.coord.store.get_shadow_storm(PROJECT_ID)
        assert storm.paused is True
        assert storm.cause is ShadowStormCause.DAILY_BUDGET


class TestLifetime:
    async def test_ending_the_lineage_removes_its_worktree_and_drops_the_stash_of_l0s_with_no_live_cell(
        self, rig,
    ):
        l0 = rig.file_l0()
        rig.coord.coordinator.notify_steward_concluded(
            LINEAGE_ID, l0.id, StewardReescalatedL1(esc_id='esc-4242-99'),
        )
        await rig.coord.coordinator.join()
        await rig.handle(rig.file_l0())
        lineage_dir = rig.workspace.root / rig.workspace.created[0][0]

        rig.coord.coordinator.notify_steward_ended(LINEAGE_ID)
        await rig.coord.coordinator.join()

        assert rig.workspace.removed == [lineage_dir]
        await rig.handle(l0)
        assert rig.cell_of(l0).state is _S.AWAITING_REFERENCE

    async def test_a_conclusion_outlives_its_lineage_while_its_cell_is_held(self, rig):
        l0 = rig.file_l0()
        rig.queue.resolve(
            l0.id, 'Auto-dismissed: re-escalated to level 1 — cap', dismiss=True, resolved_by='steward',
        )
        rig.coord.coordinator.notify_steward_concluded(
            LINEAGE_ID, l0.id, StewardReescalatedL1(esc_id='esc-4242-99'),
        )
        await rig.coord.coordinator.join()
        rig.agent.block = asyncio.Event()
        rig.coord.coordinator.notify_steward_l0(rig.l0(l0, production_mode='fresh_per_l0'))
        await wait_responsive(rig.agent.started.wait(), label='the shadow steward agent to start')
        lineage_dir = rig.workspace.root / rig.workspace.created[0][0]

        rig.coord.coordinator.notify_steward_ended(LINEAGE_ID)
        await wait_responsive(rig.lineages.ended.wait(), label='the lineage to end')
        rig.agent.block.set()
        await rig.coord.coordinator.join()

        cell = rig.cell_of(l0)
        assert cell.state is _S.SETTLED
        assert cell.reference_kind is ReferenceKind.L0_ESCALATED
        assert rig.workspace.removed == [lineage_dir]

    async def test_a_give_up_queued_behind_the_lineage_when_it_ends_still_settles(self, tmp_path, costs):
        rig = _build(tmp_path, costs)
        rig.agent.block = asyncio.Event()
        first = rig.file_l0()
        rig.coord.coordinator.notify_steward_l0(rig.l0(first, production_mode='fresh_per_l0'))
        await wait_responsive(rig.agent.started.wait(), label='the first shadow steward agent to start')
        give_up = rig.file_l0()
        rig.coord.coordinator.notify_steward_l0(rig.l0(give_up, production_mode='fresh_per_l0'))
        await poll_responsive(
            lambda: give_up.id in rig.lineages.joined,
            label='the give-up cell to join the lineage',
        )

        rig.queue.resolve(
            give_up.id, 'Auto-dismissed: re-escalated to level 1 — cap', dismiss=True, resolved_by='steward',
        )
        rig.coord.coordinator.notify_steward_concluded(
            LINEAGE_ID, give_up.id, StewardReescalatedL1(esc_id='esc-4242-99'),
        )
        rig.coord.coordinator.notify_steward_ended(LINEAGE_ID)
        await wait_responsive(rig.lineages.ended.wait(), label='the lineage to end')
        rig.agent.block.set()
        await rig.coord.coordinator.join()

        cell = rig.cell_of(give_up)
        assert cell.state is _S.SETTLED
        assert cell.reference_kind is ReferenceKind.L0_ESCALATED
        assert len(rig.agent.invocations) == 2
        assert rig.agent.invocations[1].get('resume_session_id') == 's1'
        assert len(rig.workspace.removed) == 1

    async def test_aclose_removes_lingering_lineage_worktrees(self, rig):
        await rig.handle(rig.file_l0())
        lineage_dir = rig.workspace.root / rig.workspace.created[0][0]

        await rig.coord.coordinator.aclose()

        assert rig.workspace.removed == [lineage_dir]

    async def test_reconcile_on_start_reclaims_orphaned_lineage_worktrees(self, rig):
        orphan = rig.workspace.root / f'shadow_{TASK_ID}_lineage{"e" * 32}'
        orphan.mkdir(parents=True)

        await rig.coord.coordinator.reconcile_on_start()

        assert rig.workspace.removed == [orphan]
