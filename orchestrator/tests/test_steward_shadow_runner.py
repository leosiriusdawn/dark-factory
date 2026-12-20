"""The lineage-owning steward shadow runner (task 5820): ``evals/steward_shadow_runner.py``.

One eval worktree per production ``TaskSteward`` lineage, reseeded per cell,
carrying the arm's session (resume) or digest (fresh_per_l0) across the
lineage's L0s. Worktree operations and the one-L0 run are faked.
"""

from __future__ import annotations

import asyncio
from pathlib import Path

import pytest
from _orch_helpers import wait_responsive
from _steward_shadow_doubles import (
    LINEAGE_ID,
    FakeRunL0,
    FakeWorkspace,
    session_mode_refusal,
    steward_cell,
    steward_l0,
)
from shared.eval_lane import SHADOW_FIXTURE_ID_RE

from orchestrator.config import OrchestratorConfig
from orchestrator.evals.shadow_cell import ShapeNotWired
from orchestrator.evals.steward_shadow_runner import StewardShadowRunner
from orchestrator.shadow_run_contract import CellRequest, RunEnd
from orchestrator.shadow_steward import steward_arm_config
from orchestrator.shadow_types import ShadowShape, ShadowSubject
from orchestrator.steward_session_mode import StewardSessionMode, other_session_mode

pytestmark = pytest.mark.asyncio

_OTHER_LINEAGE = 'e' * 32


class _Rig:
    def __init__(self, tmp_path: Path) -> None:
        self.tmp_path = tmp_path
        self.base = OrchestratorConfig(project_root=tmp_path / 'project')
        self.workspace = FakeWorkspace(tmp_path / 'eval-worktrees')
        self.results_dir = tmp_path / 'results'
        self.run_l0 = FakeRunL0(self.results_dir)
        self.runner = StewardShadowRunner(
            self.base,
            usage_gate=None,
            results_dir=self.results_dir,
            workspace=self.workspace,
            run_l0=self.run_l0,
        )
        self._cells = 0

    def request(
        self,
        *,
        arm: StewardSessionMode = 'resume',
        lineage_id: str = LINEAGE_ID,
        base_sha: str = 'a' * 40,
    ) -> CellRequest:
        self._cells += 1
        escalation_id = f'esc-4242-{self._cells}'
        cell = steward_cell(
            cell_id=f'01JSTEWARD{self._cells:016d}',
            escalation_id=escalation_id,
            candidate=arm,
            incumbent=other_session_mode(arm),
            base_sha=base_sha,
        )
        l0 = steward_l0(
            escalation_id, worktree=self.tmp_path / 'prod', lineage_id=lineage_id,
            production_mode=other_session_mode(arm),
        )
        return CellRequest(
            cell=cell, task=dict(l0.task),
            candidate=steward_arm_config(arm, model='opus', effort='high', max_turns=100),
            steward=l0,
        )

    async def cycle(self, request: CellRequest):
        worktree = await self.runner.prepare(request)
        try:
            return worktree, await self.runner.run(request, worktree)
        finally:
            await self.runner.release(request, worktree)


@pytest.fixture
def rig(tmp_path: Path) -> _Rig:
    return _Rig(tmp_path)


class TestWorktrees:
    async def test_a_lineages_first_cell_creates_one_worktree_at_its_base(self, rig: _Rig):
        worktree = await rig.runner.prepare(rig.request(base_sha='a' * 40))

        [(fixture_id, sha)] = rig.workspace.created
        assert sha == 'a' * 40
        assert worktree.exists()
        assert worktree.parent.name == fixture_id
        assert rig.workspace.reseeded == []

    async def test_the_next_cell_reuses_the_worktree_reseeded_to_its_base(self, rig: _Rig):
        first, _ = await rig.cycle(rig.request(base_sha='a' * 40))
        second = await rig.runner.prepare(rig.request(base_sha='b' * 40))

        assert second == first
        assert len(rig.workspace.created) == 1
        assert rig.workspace.reseeded == [(first, 'b' * 40)]

    async def test_another_lineage_gets_its_own_worktree(self, rig: _Rig):
        first = await rig.runner.prepare(rig.request())
        other = await rig.runner.prepare(rig.request(lineage_id=_OTHER_LINEAGE))

        assert other != first
        assert len(rig.workspace.created) == 2

    async def test_the_lineage_directory_is_named_by_a_shadow_fixture_id(self, rig: _Rig):
        worktree = await rig.runner.prepare(rig.request())

        name = worktree.parent.name
        assert SHADOW_FIXTURE_ID_RE.fullmatch(name)
        assert name.startswith('shadow_4242_')
        assert LINEAGE_ID in name


class TestCarriedMemory:
    async def test_a_completed_run_reports_its_steward_measurement(self, rig: _Rig):
        request = rig.request(arm='resume')
        _, outcome = await rig.cycle(request)

        assert outcome.end is RunEnd.COMPLETED
        assert outcome.metrics is None
        assert outcome.steward is not None
        assert outcome.steward.escalation_id == request.cell.escalation_id
        assert outcome.result_path == rig.results_dir / f'steward-{request.cell.cell_id}.json'
        assert outcome.cost_usd == outcome.steward.cost_usd
        assert outcome.served_model == 'claude-opus-4-7'
        assert outcome.cost_credits == 0.0

    async def test_a_capped_run_reports_the_cap_and_no_measurement(self, rig: _Rig):
        rig.run_l0.end = RunEnd.USAGE_CAP
        _, outcome = await rig.cycle(rig.request())

        assert outcome.end is RunEnd.USAGE_CAP
        assert outcome.steward is None

    async def test_the_resume_arm_is_handed_the_previous_runs_session(self, rig: _Rig):
        first, _ = await rig.cycle(rig.request(arm='resume'))
        await rig.cycle(rig.request(arm='resume'))

        one, two = rig.run_l0.runs
        assert (one.carried_session_id, one.carried_total_usd) == (None, None)
        assert (two.carried_session_id, two.carried_total_usd) == ('s1', 1.0)
        assert one.worktree == two.worktree == first

    async def test_the_fresh_arm_is_handed_the_growing_digest_and_no_session(self, rig: _Rig):
        for _ in range(3):
            await rig.cycle(rig.request(arm='fresh_per_l0'))

        runs = rig.run_l0.runs
        assert [run.carried_session_id for run in runs] == [None, None, None]
        assert [len(run.handled) for run in runs] == [0, 1, 2]
        assert [entry.escalation_id for entry in runs[2].handled] == ['esc-4242-1', 'esc-4242-2']

    async def test_an_arm_change_drops_the_carried_session(self, rig: _Rig):
        await rig.cycle(rig.request(arm='resume'))
        await rig.cycle(rig.request(arm='fresh_per_l0'))
        await rig.cycle(rig.request(arm='resume'))

        runs = rig.run_l0.runs
        assert runs[1].carried_session_id is None
        assert runs[2].carried_session_id is None

    async def test_lineages_carry_apart(self, rig: _Rig):
        await rig.cycle(rig.request(arm='resume'))
        await rig.cycle(rig.request(arm='resume', lineage_id=_OTHER_LINEAGE))

        assert rig.run_l0.runs[1].carried_session_id is None


class TestConcurrency:
    async def test_two_cells_of_one_lineage_never_run_concurrently(self, rig: _Rig):
        first_request = rig.request()
        first = await rig.runner.prepare(first_request)
        second_request = rig.request()
        waiting = asyncio.create_task(rig.runner.prepare(second_request))
        for _ in range(5):
            await asyncio.sleep(0)
        assert not waiting.done()

        await rig.runner.release(first_request, first)
        second = await wait_responsive(waiting, label='the second cell of the lineage to be prepared')

        assert second == first
        assert rig.workspace.reseeded == [(first, second_request.cell.base_sha)]
        await rig.runner.release(second_request, second)

    async def test_another_lineage_does_not_wait(self, rig: _Rig):
        await rig.runner.prepare(rig.request())
        other = await wait_responsive(
            rig.runner.prepare(rig.request(lineage_id=_OTHER_LINEAGE)),
            label='a cell of another lineage to be prepared',
        )
        assert other.exists()


class TestLifetime:
    async def test_release_keeps_the_worktree_while_the_lineage_lives(self, rig: _Rig):
        worktree, _ = await rig.cycle(rig.request())

        assert worktree.exists()
        assert rig.workspace.removed == []

    async def test_ending_an_idle_lineage_removes_its_worktree_at_once(self, rig: _Rig):
        worktree, _ = await rig.cycle(rig.request())

        await rig.runner.end_lineage(LINEAGE_ID)

        assert rig.workspace.removed == [worktree.parent]
        assert not worktree.parent.exists()

    async def test_ending_a_held_lineage_removes_its_worktree_at_release(self, rig: _Rig):
        request = rig.request()
        worktree = await rig.runner.prepare(request)

        await rig.runner.end_lineage(LINEAGE_ID)
        assert rig.workspace.removed == []

        await rig.runner.release(request, worktree)
        assert rig.workspace.removed == [worktree.parent]

    async def test_a_cell_after_the_lineage_ended_carries_nothing_and_cleans_up(self, rig: _Rig):
        await rig.cycle(rig.request(arm='resume'))
        await rig.cycle(rig.request(arm='fresh_per_l0'))
        await rig.runner.end_lineage(LINEAGE_ID)

        late_resume, _ = await rig.cycle(rig.request(arm='resume'))
        late_fresh, _ = await rig.cycle(rig.request(arm='fresh_per_l0'))

        after = rig.run_l0.runs[2:]
        assert after[0].carried_session_id is None
        assert after[1].handled == ()
        assert rig.workspace.removed[-2:] == [late_resume.parent, late_fresh.parent]

    async def test_a_cell_queued_when_the_lineage_ends_still_runs_with_its_session(self, rig: _Rig):
        holder_request = rig.request(arm='resume')
        holder = await rig.runner.prepare(holder_request)
        await rig.runner.run(holder_request, holder)
        queued_request = rig.request(arm='resume')
        queued = asyncio.create_task(rig.runner.prepare(queued_request))
        for _ in range(5):
            await asyncio.sleep(0)

        await rig.runner.end_lineage(LINEAGE_ID)
        await rig.runner.release(holder_request, holder)
        assert rig.workspace.removed == []

        worktree = await wait_responsive(queued, label='the queued cell of the ended lineage')
        ran = await rig.runner.run(queued_request, worktree)
        assert ran.steward is not None
        assert rig.run_l0.runs[1].carried_session_id == 's1'
        assert worktree == holder

        await rig.runner.release(queued_request, worktree)
        assert rig.workspace.removed == [holder.parent]

    async def test_a_queued_cell_cancelled_after_the_lineage_ends_leaves_removal_to_the_holder(
        self, rig: _Rig,
    ):
        holder_request = rig.request()
        holder = await rig.runner.prepare(holder_request)
        queued = asyncio.create_task(rig.runner.prepare(rig.request()))
        for _ in range(5):
            await asyncio.sleep(0)
        await rig.runner.end_lineage(LINEAGE_ID)

        queued.cancel()
        with pytest.raises(asyncio.CancelledError):
            await wait_responsive(queued, label='the cancelled queued cell to unwind')
        assert rig.workspace.removed == []

        await rig.runner.release(holder_request, holder)
        assert rig.workspace.removed == [holder.parent]

    async def test_a_queued_cell_whose_reseed_fails_on_an_ended_lineage_removes_the_worktree(
        self, rig: _Rig,
    ):
        holder_request = rig.request()
        holder = await rig.runner.prepare(holder_request)
        queued = asyncio.create_task(rig.runner.prepare(rig.request()))
        for _ in range(5):
            await asyncio.sleep(0)
        await rig.runner.end_lineage(LINEAGE_ID)
        rig.workspace.reseed_error = RuntimeError('reseed failed')

        await rig.runner.release(holder_request, holder)
        assert rig.workspace.removed == []

        with pytest.raises(RuntimeError, match='reseed failed'):
            await wait_responsive(queued, label='the queued cell whose reseed fails')
        assert rig.workspace.removed == [holder.parent]

    async def test_a_lineage_ended_before_its_first_cell_is_removed_at_that_cells_release(
        self, rig: _Rig,
    ):
        await rig.runner.end_lineage(LINEAGE_ID)

        worktree, _ = await rig.cycle(rig.request())

        assert rig.workspace.removed == [worktree.parent]
        assert not worktree.parent.exists()

    async def test_ending_an_unknown_lineage_removes_nothing_now(self, rig: _Rig):
        await rig.runner.end_lineage('0' * 32)
        assert rig.workspace.removed == []

    async def test_aclose_removes_every_lineage_worktree(self, rig: _Rig):
        first, _ = await rig.cycle(rig.request())
        other, _ = await rig.cycle(rig.request(lineage_id=_OTHER_LINEAGE))

        await rig.runner.aclose()

        assert sorted(rig.workspace.removed) == sorted([first.parent, other.parent])

    async def test_reclaim_removes_only_steward_lineage_directories(self, rig: _Rig):
        left_by_a_dead_runner = await rig.runner.prepare(rig.request())
        orphan = left_by_a_dead_runner.parent
        cell_dirs = [
            rig.workspace.root / 'shadow_4242_01JCELLAAAAAAAAAAAAAAAAAAA',
            rig.workspace.root / f'shadow_4242_{"a" * 32}',
        ]
        for cell_dir in cell_dirs:
            cell_dir.mkdir(parents=True)
        fresh = StewardShadowRunner(
            rig.base, usage_gate=None, results_dir=rig.results_dir,
            workspace=rig.workspace, run_l0=rig.run_l0,
        )

        await fresh.reclaim_orphans()

        assert rig.workspace.removed == [orphan]
        assert all(cell_dir.exists() for cell_dir in cell_dirs)


class TestRefusal:
    @pytest.mark.parametrize(
        'shape', [shape for shape in ShadowShape if shape is not ShadowShape.STEWARD],
    )
    async def test_a_cell_of_another_shape_is_refused_before_any_worktree(
        self, rig: _Rig, shape: ShadowShape,
    ):
        request = rig.request()
        cell = steward_cell(
            shape=shape,
            escalation_id='esc-4242-9' if shape.subject is ShadowSubject.L0 else None,
        )
        other = CellRequest(cell=cell, task=request.task, candidate=request.candidate)

        with pytest.raises(ShapeNotWired, match='StewardShadowRunner'):
            await rig.runner.prepare(other)
        assert rig.workspace.created == []

    async def test_a_cell_naming_no_session_mode_is_refused_before_its_run(self, rig: _Rig):
        request = rig.request()
        refused = CellRequest(
            cell=steward_cell(candidate='carry'), task=request.task, candidate=request.candidate,
            steward=request.steward,
        )
        worktree = await rig.runner.prepare(refused)
        try:
            with pytest.raises(ValueError, match=session_mode_refusal('carry')):
                await rig.runner.run(refused, worktree)
        finally:
            await rig.runner.release(refused, worktree)
        assert rig.run_l0.runs == []
