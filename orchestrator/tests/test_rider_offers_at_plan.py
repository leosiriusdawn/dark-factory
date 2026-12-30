"""Rider offers at the plan boundary: ``TaskWorkflow._plan`` in observe mode (plans/followup-riders-prd.md §4.1).

Sketch rows 1 and 21 of the PRD, over the scene of ``_rider_plan_scene.py``.
"""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest
from _rider_plan_scene import HOST, R1, R2, A, C, make_scene, offer_row

from orchestrator.branch_growth import GrowthFiring
from orchestrator.config import RidersConfig
from orchestrator.event_store import EventType
from orchestrator.scheduler import BlastRadiusResult, TaskStoreUnreadable
from orchestrator.workflow import WorkflowOutcome

pytestmark = pytest.mark.medium

GROWTH = GrowthFiring(branch_commits=25, reviewed_at_commits=0, threshold=20)


@pytest.mark.asyncio
class TestOffersAtThePlanBoundary:
    async def test_sketch_row_1_offers_the_riders_inside_the_host_keys(self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
        f = make_scene(tmp_path, monkeypatch)

        assert await f.wf._plan() is WorkflowOutcome.PLANNED

        assert f.offered() == [offer_row(R1, 1), offer_row(R2, 2)]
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
        f = make_scene(tmp_path, monkeypatch)

        await f.wf._plan()

        assert f.scheduler.read_tasks_calls == [['pending']]

    async def test_riders_disabled_reads_nothing_and_records_nothing(self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
        f = make_scene(tmp_path, monkeypatch, riders=RidersConfig(enabled=False))

        assert await f.wf._plan() is WorkflowOutcome.PLANNED

        assert f.scheduler.read_tasks_calls == []
        assert f.apply_calls() == []
        assert f.offered() == []
        assert f.skipped() == []

    async def test_row_21_an_unreadable_pool_is_a_typed_skip_and_the_plan_stands(self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
        f = make_scene(tmp_path, monkeypatch)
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
        f = make_scene(tmp_path, monkeypatch, prd_host=True)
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
        f = make_scene(tmp_path, monkeypatch, reply={'error': 'store is down', 'error_type': 'TaskmasterError'})

        assert await f.wf._plan() is WorkflowOutcome.PLANNED

        assert len(f.apply_calls()) == 1
        skipped = f.skipped()
        assert [(row['host'], row['reason']) for row in skipped] == [(HOST, 'ledger_write_failed')]
        assert 'store is down' in skipped[0]['error']
        assert f.offered() == []

    async def test_a_raising_verb_records_no_offer(self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
        def raising(_arguments: dict[str, Any]) -> dict[str, Any]:
            raise ConnectionError('fused-memory unreachable')

        f = make_scene(tmp_path, monkeypatch, reply=raising)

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

        f = make_scene(tmp_path, monkeypatch, reply=r2_not_found)

        assert await f.wf._plan() is WorkflowOutcome.PLANNED

        assert f.offered() == [offer_row(R1, 1)]
        assert f.skipped() == []

    async def test_a_plan_scope_lock_conflict_requeues_without_offers(self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
        f = make_scene(tmp_path, monkeypatch, dispatched_files=(A,))
        f.scheduler.blast_radius_result = BlastRadiusResult(applied=False)

        assert await f.wf._plan() is WorkflowOutcome.REQUEUED

        assert f.scheduler.read_tasks_calls == []
        assert f.apply_calls() == []
        assert f.offered() == []
        assert f.skipped() == []

    async def test_a_prd_host_no_pending_host_covers_is_offered_the_riders(self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
        f = make_scene(tmp_path, monkeypatch, prd_host=True)

        assert await f.wf._plan() is WorkflowOutcome.PLANNED

        assert f.offered() == [offer_row(R1, 1), offer_row(R2, 2)]

    async def test_an_excluded_prd_host_reads_no_pool_and_records_nothing(self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
        f = make_scene(tmp_path, monkeypatch, prd_host=True, riders=RidersConfig(enabled=True, exclude_prd_hosts=True))

        assert await f.wf._plan() is WorkflowOutcome.PLANNED

        assert f.scheduler.read_tasks_calls == []
        assert f.apply_calls() == []
        assert f.offered() == []
        assert f.skipped() == []

    async def test_a_reply_outside_the_outcome_model_is_a_write_failure(self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
        def promoted(arguments: dict[str, Any]) -> dict[str, Any]:
            return {
                'host_id': arguments['host_id'],
                'outcomes': [{'rider_id': R1, 'applied': 'promoted', 'reason': None}],
            }

        f = make_scene(tmp_path, monkeypatch, reply=promoted)

        assert await f.wf._plan() is WorkflowOutcome.PLANNED

        assert [(row['host'], row['reason']) for row in f.skipped()] == [(HOST, 'ledger_write_failed')]
        assert f.offered() == []

    async def test_a_low_priority_host_is_offered_nothing(self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
        f = make_scene(tmp_path, monkeypatch, priority='low')

        assert await f.wf._plan() is WorkflowOutcome.PLANNED

        assert f.scheduler.read_tasks_calls == []
        assert f.apply_calls() == []
        assert f.offered() == []
        assert f.skipped() == []


@pytest.mark.asyncio
class TestOffersAtTheRevalidationSkip:
    """The Lever-B exit: a re-dispatch over an existing plan is offered again, with no architect pass."""

    async def test_the_skip_exit_records_offers(self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
        f = make_scene(tmp_path, monkeypatch, revalidation_skip_enabled=True)
        f.stage_stamped_plan()

        assert await f.wf._plan() is WorkflowOutcome.PLANNED

        assert f.invoke.await_count == 0
        assert [row['data']['reason'] for row in f.rows(EventType.phase_skipped)] == ['revalidation_skipped_no_overlap']
        assert f.offered() == [offer_row(R1, 1), offer_row(R2, 2)]
        assert len(f.apply_calls()) == 1

    async def test_a_refused_widen_on_the_skip_requeues_without_offers(self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
        f = make_scene(tmp_path, monkeypatch, revalidation_skip_enabled=True, dispatched_files=(A,))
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
        f = make_scene(tmp_path, monkeypatch)

        assert await f.wf._plan() is WorkflowOutcome.PLANNED
        assert await f.wf._revalidate_on_branch_growth(GROWTH) is None

        assert f.invoke.await_count == 2
        assert [row['data']['trigger'] for row in f.rows(EventType.plan_revalidated)] == ['growth']
        assert f.scheduler.read_tasks_calls == [['pending']]
        assert len(f.apply_calls()) == 1
        assert f.offered() == [offer_row(R1, 1), offer_row(R2, 2)]
        assert f.skipped() == []

    async def test_a_host_whose_plan_phase_made_no_offers_gets_none(self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
        """A single-session or adopted-plan host reaches the growth pass this way (sketch row 20)."""
        f = make_scene(tmp_path, monkeypatch)
        f.stage_stamped_plan()

        assert await f.wf._revalidate_on_branch_growth(GROWTH) is None

        assert [row['data']['trigger'] for row in f.rows(EventType.plan_revalidated)] == ['growth']
        assert f.scheduler.read_tasks_calls == []
        assert f.apply_calls() == []
        assert f.offered() == []
        assert f.skipped() == []
