"""The end-to-end shape, the confirm stage, run live beside a real production workflow (task 5391).

``plans/live-shadow-eval-prd.md`` η. A candidate listed in
``end_to_end_candidates`` opens one end-to-end cell at production's PLAN
entry: its own architect plans and its own implementer executes, at
production's base, in a worktree no ref names. Landed, the cell pairs on the
report against production's whole-run spend. An unlisted candidate opens
nothing and says why. Both run production to its end and hold its TaskReport
equal to the same run with no coordinator.

The rig is ``_shadow_live_rig.py``: a real eval-mode production workflow and
the real coordinator, runners, stores and worktrees; only the agent subprocess
is faked.
"""

from __future__ import annotations

import contextlib
from collections.abc import AsyncIterator
from pathlib import Path
from unittest.mock import AsyncMock

import pytest
import pytest_asyncio
from _briefing_helpers import MEMORY_TRANSPORT
from _eval_config_lookup import named_eval_config
from _shadow_live_rig import (
    PRODUCTION_IMPLEMENTER,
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
from shared.eval_lane import is_eval_worktree_path

from orchestrator.evals.shadow_report import read_shadow_report
from orchestrator.event_store import EventType
from orchestrator.shadow_types import ReferenceKind, ShadowCellState, ShadowShape

pytestmark = [pytest.mark.usefixtures(
    'code_default_config', _derive_meta_root_like_production.__name__,
), pytest.mark.medium]

CANDIDATE = PRODUCTION_IMPLEMENTER
LANDED_SHA = 'd' * 40
PRODUCTION_SPEND_USD = 4.5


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


async def _land(wired: WiredRun) -> None:
    await wired.coordinator.on_merge_finalized(
        {'task_id': TASK_ID, 'state': 'done', 'merge_sha': LANDED_SHA},
    )
    await wired.coordinator.join()


@pytest.mark.asyncio
class TestAListedCandidate:
    async def test_plans_and_executes_its_own_cell_at_productions_base_and_pairs_by_dollars_per_done(
        self, live,
    ):
        candidate = named_eval_config(CANDIDATE)
        base = live.base_config(shadow_config(
            CANDIDATE, shapes=[ShadowShape.END_TO_END], end_to_end_candidates=[CANDIDATE],
        ))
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
        [cell] = wired.cells(shape=ShadowShape.END_TO_END)
        base_sha = wired.production.scheduler.task_data[TASK_ID]['metadata']['branch_base_sha']
        assert (cell.candidate, cell.state, cell.plan_source) == (
            CANDIDATE, ShadowCellState.AWAITING_REFERENCE, None,
        )
        assert cell.base_sha == base_sha == wired.production.base_sha

        assert cell.worktree_path is not None
        cell_root = Path(cell.worktree_path)
        assert held == cell_root
        assert (held_detached, held_head) == (True, base_sha)
        for role in ('architect', 'implementer'):
            invocations = live.agents.invocations_under(cell_root, role)
            assert invocations, role
            assert {(inv.model, inv.effort) for inv in invocations} == {
                (candidate.model, candidate.effort),
            }

        assert refs_naming(wired.production.repo, cell) == [tip_ref_line(cell)]
        assert fixture_id_of(cell) not in refs_of(wired.production.repo)
        assert wired.events_of(EventType.merge_queued) == []
        assert wired.production.merge_queue.empty()

        await seed_production_cost(
            wired.store.db_path, wired.coordinator.project_id, TASK_ID,
            PRODUCTION_SPEND_USD, cell.opened_at,
        )
        await _land(wired)

        [settled] = wired.cells(shape=ShadowShape.END_TO_END)
        assert (settled.state, settled.reference_kind) == (ShadowCellState.SETTLED, ReferenceKind.LANDED)
        report = await read_shadow_report(
            wired.store.db_path, project_id=wired.coordinator.project_id,
            shape=ShadowShape.END_TO_END, candidate=None, n_min=12,
        )
        [line] = report.lines
        assert (line.key.candidate, line.pairs) == (CANDIDATE, 1)
        assert line.incumbent_cost.usd_per_outcome == PRODUCTION_SPEND_USD


@pytest.mark.asyncio
class TestAnUnlistedCandidate:
    async def test_opens_no_cell_and_names_the_refusal(self, live):
        base = live.base_config(shadow_config(
            CANDIDATE, shapes=[ShadowShape.END_TO_END], end_to_end_candidates=[],
        ))
        baseline = await live.baseline(base)
        wired = live.wire(base)

        workflow, terminal = await wired.run()
        await wired.coordinator.join()

        assert report_of(workflow, terminal) == baseline
        assert wired.cells() == []
        skipped = wired.events_of(EventType.shadow_cell_skipped)
        assert [
            (row['data']['reason'], row['data']['shape'], row['data']['candidate'])
            for row in skipped
        ] == [('shape_disabled', 'end-to-end', CANDIDATE)]
        assert not any(is_eval_worktree_path(inv.cwd) for inv in live.agents.invocations)
