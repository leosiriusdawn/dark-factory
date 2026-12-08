"""The B+H integration gate: PRD boundary rows run live beside a real production workflow (task 5388).

``plans/live-shadow-eval-prd.md`` §Boundary tests, rows 1, 3, 8, 13 and 14,
and the implementer open timing of the 2026-11-25 amendment. Every row runs
production to its end, then joins the coordinator, and holds production's
TaskReport equal to the same run with no coordinator at all: a shadow cell
never changes the production slot it shadows.

The rig is ``_shadow_live_rig.py``: a real eval-mode production workflow and
the real coordinator, runner, stores and worktrees; only the agent subprocess
is faked.
"""

from __future__ import annotations

import ast
import json
from collections.abc import AsyncIterator
from pathlib import Path
from unittest.mock import AsyncMock

import pytest
import pytest_asyncio
from _briefing_helpers import MEMORY_TRANSPORT
from _shadow_live_rig import (
    CANDIDATES,
    HELD_STATES,
    TASK_ID,
    LiveShadow,
    WiredRun,
    eval_root_of,
    fixture_id_of,
    head_of,
    is_detached,
    is_under,
    refs_of,
    report_of,
    saturated_host,
    shadow_config,
)
from _workflow_helpers import _derive_meta_root_like_production
from shared.cost_store import CostStore

from orchestrator import shadow_eval
from orchestrator.agents import sandbox_dispatch
from orchestrator.config import SandboxConfig
from orchestrator.evals.shadow_runner import fresh_plan
from orchestrator.event_store import EventType
from orchestrator.shadow_types import ShadowCellState

pytestmark = [pytest.mark.usefixtures(
    'code_default_config', _derive_meta_root_like_production.__name__,
), pytest.mark.medium]

_MERGE_CLIENTS = frozenset({
    'enqueue_merge_request',
    'register_and_enqueue_merge_request',
    'coalesce_or_enqueue_merge_request',
})


@pytest_asyncio.fixture
async def live(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[LiveShadow]:
    monkeypatch.setattr(
        MEMORY_TRANSPORT, AsyncMock(side_effect=ConnectionRefusedError(111, 'Connection refused')),
    )
    async with CostStore(tmp_path / 'costs.db') as costs:
        rig = LiveShadow(tmp_path, monkeypatch, costs)
        try:
            yield rig
        finally:
            await rig.aclose()


def _skips(wired: WiredRun) -> list[tuple[str, str]]:
    return sorted(
        (event['data']['candidate'], event['data']['reason'])
        for event in wired.events_of(EventType.shadow_cell_skipped)
    )


def _imports_of(path: Path) -> set[str]:
    """Every module and name a source file imports directly."""
    names: set[str] = set()
    for node in ast.walk(ast.parse(path.read_text())):
        if isinstance(node, ast.Import):
            names.update(alias.name for alias in node.names)
        elif isinstance(node, ast.ImportFrom):
            names.add(node.module or '')
            names.update(alias.name for alias in node.names)
    return names


@pytest.mark.asyncio
class TestOpenTiming:
    async def test_the_implementer_cell_opens_when_planning_ends_and_only_once_per_task(self, live):
        base = live.base_config(shadow_config())
        baseline = await live.baseline(base)
        wired = live.wire(base)
        live.agents.hold()

        workflow, terminal = await wired.run()
        held = await live.agents.until_held(len(CANDIDATES))
        fixtures = [json.loads((cwd.parent / 'fixture.json').read_text()) for cwd in held]
        live.agents.release()
        await wired.coordinator.join()

        assert report_of(workflow, terminal) == baseline
        assert 'architect' in live.agents.calls
        [read] = wired.reads.reads
        assert read.task_id == TASK_ID
        assert read.plan is not None
        cells = wired.cells()
        assert sorted(cell.candidate for cell in cells) == sorted(CANDIDATES)
        assert {cell.state for cell in cells} == {ShadowCellState.AWAITING_REFERENCE}
        assert _skips(wired) == []
        for fixture in fixtures:
            assert fixture['plan'] == {**fresh_plan(read.plan), 'task_id': fixture['id']}

        await wired.run()
        await wired.coordinator.join()

        assert len(wired.cells()) == len(CANDIDATES)
        assert _skips(wired) == sorted((name, 'already_open') for name in CANDIDATES)


@pytest.mark.asyncio
class TestRow1EachSampledCandidateOpens:
    async def test_two_candidates_hold_two_detached_cells_at_the_task_base(self, live):
        base = live.base_config(shadow_config())
        baseline = await live.baseline(base)
        wired = live.wire(base)
        live.agents.hold()

        workflow, terminal = await wired.run()
        await live.agents.until_held(len(CANDIDATES))
        held = wired.cells(states=HELD_STATES)
        worktrees = [Path(cell.worktree_path) for cell in held if cell.worktree_path]
        heads = {head_of(path) for path in worktrees}
        detached = [is_detached(path) for path in worktrees]
        live.agents.release()
        await wired.coordinator.join()

        assert report_of(workflow, terminal) == baseline
        base_sha = wired.production.scheduler.task_data[TASK_ID]['metadata']['branch_base_sha']
        assert base_sha == wired.production.base_sha
        assert len(held) == 2
        assert len(set(worktrees)) == 2
        assert all(is_under(path, eval_root_of(wired.production)) for path in worktrees)
        assert heads == {base_sha}
        assert detached == [True, True]
        assert {cell.base_sha for cell in held} == {base_sha}
        opened = wired.events_of(EventType.shadow_cell_opened)
        assert sorted(event['data']['candidate'] for event in opened) == sorted(CANDIDATES)


@pytest.mark.asyncio
class TestRow3IsolationUnavailable:
    async def test_an_unwrapped_sandbox_opens_no_cell_and_pauses_nothing(self, live):
        base = live.base_config(shadow_config(), sandbox=SandboxConfig(enabled=True, backend='none'))
        sandbox_dispatch.set_backend(base.sandbox.backend)
        baseline = await live.baseline(base)
        wired = live.wire(base, isolation=None)

        workflow, terminal = await wired.run()
        await wired.coordinator.join()

        assert report_of(workflow, terminal) == baseline
        assert wired.cells() == []
        assert _skips(wired) == sorted((name, 'isolation_unavailable') for name in CANDIDATES)
        assert wired.coordinator.storm_state().paused is False


@pytest.mark.asyncio
class TestRow8HostSaturated:
    async def test_a_saturated_host_skips_the_cell_and_production_proceeds(self, live):
        psi, sample = saturated_host()
        base = live.base_config(shadow_config(), psi=psi)
        baseline = await live.baseline(base)
        wired = live.wire(base, host=sample)

        workflow, terminal = await wired.run()
        await wired.coordinator.join()

        assert report_of(workflow, terminal) == baseline
        assert wired.cells() == []
        assert _skips(wired) == sorted((name, 'host_saturated') for name in CANDIDATES)


@pytest.mark.asyncio
class TestRow13NeverReachesTheMergeLane:
    async def test_a_cell_that_ran_left_no_ref_no_merge_request_and_no_lane_worktree(self, live):
        base = live.base_config(shadow_config(CANDIDATES[0]))
        baseline = await live.baseline(base)
        wired = live.wire(base)

        workflow, terminal = await wired.run()
        await wired.coordinator.join()

        assert report_of(workflow, terminal) == baseline
        [cell] = wired.cells()
        assert cell.state is ShadowCellState.AWAITING_REFERENCE
        refs = refs_of(wired.production.repo)
        assert cell.cell_id not in refs
        assert fixture_id_of(cell) not in refs
        assert wired.events_of(EventType.merge_queued) == []
        assert wired.production.merge_queue.empty()
        assert cell.worktree_path is not None
        lane_base = wired.production.git_ops.worktree_base
        assert Path(cell.worktree_path).parent != lane_base
        assert not is_under(Path(cell.worktree_path), lane_base)


def test_row_13_the_coordinator_module_imports_no_merge_client():
    imported = _imports_of(Path(shadow_eval.__file__))

    assert not {name for name in imported if name.startswith('orchestrator.merge_lane')}
    assert not imported & _MERGE_CLIENTS


async def _failing_eval(*_args, **_kwargs):
    raise RuntimeError('shadow runner exploded')


@pytest.mark.asyncio
class TestRow14RunnerFailureIsContained:
    async def test_production_returns_while_its_cell_still_runs(self, live):
        base = live.base_config(shadow_config(CANDIDATES[0]))
        baseline = await live.baseline(base)
        wired = live.wire(base)
        live.agents.hold()

        workflow, terminal = await wired.run()
        await live.agents.until_held(1)
        [running] = wired.cells()
        live.agents.release()
        await wired.coordinator.join()

        assert report_of(workflow, terminal) == baseline
        assert running.state is ShadowCellState.RUNNING
        [cell] = wired.cells()
        assert cell.state is ShadowCellState.AWAITING_REFERENCE

    async def test_a_raising_runner_fails_its_cell_and_production_is_unchanged(self, live, monkeypatch):
        monkeypatch.setattr('orchestrator.evals.shadow_runner.run_shadow_eval', _failing_eval)
        base = live.base_config(shadow_config(CANDIDATES[0]))
        baseline = await live.baseline(base)
        wired = live.wire(base)

        workflow, terminal = await wired.run()
        await wired.coordinator.join()

        assert report_of(workflow, terminal) == baseline
        [cell] = wired.cells()
        assert cell.state is ShadowCellState.FAILED
        assert cell.reason == 'runner_raised:RuntimeError'
        ended = wired.events_of(EventType.shadow_cell_ended)
        assert [(event['data']['state'], event['data']['reason']) for event in ended] == [
            ('failed', 'runner_raised:RuntimeError'),
        ]
        assert wired.cells(states=HELD_STATES) == []
