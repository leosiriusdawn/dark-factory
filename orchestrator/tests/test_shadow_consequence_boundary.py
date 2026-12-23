"""Boundary rows 9 and 10, the consequence instrument, run live beside a real production workflow (task 5390).

``plans/live-shadow-eval-prd.md`` §Boundary tests. Row 9: a candidate
architect that plans opens consequence leg 2, the incumbent implementer and
production's reviewer over the candidate's plan, at production's base. Row 10:
a candidate architect that declines opens no leg 2, and its decline is still a
measurement on the report. Both run production to its end and hold its
TaskReport equal to the same run with no coordinator.

The rig is ``_shadow_live_rig.py``: a real eval-mode production workflow and
the real coordinator, runners, stores and worktrees; only the agent subprocess
and the plan judge are faked.
"""

from __future__ import annotations

import contextlib
from collections.abc import AsyncIterator
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock

import pytest
import pytest_asyncio
from _briefing_helpers import MEMORY_TRANSPORT
from _shadow_live_rig import (
    TASK_ID,
    LiveShadow,
    WiredRun,
    fixture_id_of,
    head_of,
    is_detached,
    refs_naming,
    refs_of,
    report_of,
    shadow_config,
    tip_ref_line,
)
from _shadow_report_seed import seed_production_cost
from _workflow_helpers import _derive_meta_root_like_production
from shared.cost_store import CostStore

from orchestrator.config import OrchestratorConfig
from orchestrator.evals.configs import EvalConfig, get_config_by_name
from orchestrator.evals.results import load_result
from orchestrator.evals.shadow_report import ShadowReport, read_shadow_report
from orchestrator.event_store import EventType
from orchestrator.run_store import ShadowCell
from orchestrator.shadow_open_policy import cost_basis_of
from orchestrator.shadow_types import (
    CostBasis,
    PlanSource,
    ReferenceKind,
    ShadowCellState,
    ShadowShape,
)

pytestmark = [pytest.mark.usefixtures(
    'code_default_config', _derive_meta_root_like_production.__name__,
), pytest.mark.medium]

CANDIDATE = 'architect-opus-max'
LANDED_SHA = 'c' * 40
PRODUCTION_SPEND_USD = 3.5


@contextlib.asynccontextmanager
async def _rig(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[LiveShadow]:
    monkeypatch.setattr(
        MEMORY_TRANSPORT, AsyncMock(side_effect=ConnectionRefusedError(111, 'Connection refused')),
    )
    async with CostStore(tmp_path / 'costs.db') as costs:
        rig = LiveShadow(tmp_path, monkeypatch, costs)
        try:
            yield rig
        finally:
            await rig.aclose()


@pytest_asyncio.fixture
async def live(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[LiveShadow]:
    async with _rig(tmp_path, monkeypatch) as rig:
        yield rig


def _consequence_config(live: LiveShadow) -> OrchestratorConfig:
    return live.base_config(shadow_config(CANDIDATE, shapes=[ShadowShape.ARCHITECT_CONSEQUENCE]))


def _incumbent(base: OrchestratorConfig) -> EvalConfig:
    incumbent = get_config_by_name(base.shadow_eval.consequence_implementer)
    assert incumbent is not None
    return incumbent


def _only(wired: WiredRun, shape: ShadowShape) -> ShadowCell:
    [cell] = wired.cells(shape=shape)
    return cell


def _result_metrics(cell: ShadowCell) -> dict[str, Any]:
    assert cell.result_path is not None
    return load_result(cell.result_path).metrics


async def _land(wired: WiredRun) -> None:
    await wired.coordinator.on_merge_finalized(
        {'task_id': TASK_ID, 'state': 'done', 'merge_sha': LANDED_SHA},
    )
    await wired.coordinator.join()


async def _consequence_report(wired: WiredRun) -> ShadowReport:
    return await read_shadow_report(
        wired.store.db_path, project_id=wired.coordinator.project_id,
        shape=ShadowShape.ARCHITECT_CONSEQUENCE, candidate=None, n_min=12,
    )


@pytest.mark.asyncio
class TestRow9APlanningCandidateOpensLegTwo:
    async def test_leg_two_runs_the_candidates_plan_with_the_incumbent_and_the_reviewer(self, live):
        base = _consequence_config(live)
        incumbent = _incumbent(base)
        baseline = await live.baseline(base)
        wired = live.wire(base)
        live.agents.hold()

        workflow, terminal = await wired.run()
        [held] = await live.agents.until_held(1)
        held_detached, held_head = is_detached(held), head_of(held)
        live.agents.release()
        await wired.coordinator.join()

        assert report_of(workflow, terminal) == baseline
        assert live.production_unchanged(wired)
        leg_one = _only(wired, ShadowShape.ARCHITECT)
        leg_two = _only(wired, ShadowShape.ARCHITECT_CONSEQUENCE)
        base_sha = wired.production.scheduler.task_data[TASK_ID]['metadata']['branch_base_sha']
        assert leg_two.plan_source is PlanSource.CANDIDATE
        assert leg_two.parent_cell_id == leg_one.cell_id
        assert leg_two.cost_basis is cost_basis_of(incumbent) is CostBasis.METERED
        assert leg_two.base_sha == leg_one.base_sha == base_sha == wired.production.base_sha
        assert {leg_one.state, leg_two.state} == {ShadowCellState.AWAITING_REFERENCE}

        assert leg_two.worktree_path is not None
        leg_two_root = Path(leg_two.worktree_path)
        assert held == leg_two_root
        assert (held_detached, held_head) == (True, base_sha)
        implementers = live.agents.invocations_under(leg_two_root, 'implementer')
        assert implementers
        assert {(inv.model, inv.effort) for inv in implementers} == {(incumbent.model, incumbent.effort)}
        assert live.agents.invocations_under(leg_two_root, 'reviewer_comprehensive')
        assert isinstance(_result_metrics(leg_two).get('review_blocking_issues'), int)

        refs = refs_of(wired.production.repo)
        assert refs_naming(wired.production.repo, leg_one) == []
        assert refs_naming(wired.production.repo, leg_two) == [tip_ref_line(leg_two)]
        for cell in (leg_one, leg_two):
            assert fixture_id_of(cell) not in refs
        assert wired.events_of(EventType.merge_queued) == []
        assert wired.production.merge_queue.empty()

        await seed_production_cost(
            wired.store.db_path, wired.coordinator.project_id, TASK_ID,
            PRODUCTION_SPEND_USD, leg_two.opened_at,
        )
        await _land(wired)

        settled = [_only(wired, shape) for shape in (ShadowShape.ARCHITECT, ShadowShape.ARCHITECT_CONSEQUENCE)]
        assert {(cell.state, cell.reference_kind) for cell in settled} == {
            (ShadowCellState.SETTLED, ReferenceKind.LANDED),
        }
        [line] = (await _consequence_report(wired)).lines
        assert (line.key.candidate, line.pairs) == (CANDIDATE, 1)
        assert line.terminal_kinds == (('planned', 1),)
        assert line.incumbent_cost.usd_per_outcome == PRODUCTION_SPEND_USD


@pytest.mark.asyncio
class TestRow10ADecliningCandidateOpensNoLegTwo:
    async def test_the_decline_settles_as_a_measurement_and_nothing_executes(self, live):
        base = _consequence_config(live)
        live.agents.declines = True
        baseline = await live.baseline(base)
        wired = live.wire(base)

        workflow, terminal = await wired.run()
        await wired.coordinator.join()

        assert report_of(workflow, terminal) == baseline
        assert wired.cells(shape=ShadowShape.ARCHITECT_CONSEQUENCE) == []
        assert live.agents.shadow_invocations('implementer') == 0
        leg_one = _only(wired, ShadowShape.ARCHITECT)
        assert leg_one.state is ShadowCellState.AWAITING_REFERENCE

        await _land(wired)

        settled = _only(wired, ShadowShape.ARCHITECT)
        assert (settled.state, settled.reference_kind) == (ShadowCellState.SETTLED, ReferenceKind.LANDED)
        assert _result_metrics(settled)['terminal_kind'] == 'already_done'
        [line] = (await _consequence_report(wired)).lines
        assert line.terminal_kinds == (('already_done', 1),)
        assert line.pairs == 0
