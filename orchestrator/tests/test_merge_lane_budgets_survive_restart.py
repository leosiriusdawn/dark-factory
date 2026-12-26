"""The merge lane's budgets, recent-verify window and operator halt survive a restart (task 11061).

PRD ``plans/merge-pool-batches-prd.md`` ruling L12, row κ of section 8: what
the lane has spent or been told must not be refunded or forgotten because the
process that held it died.  Each restart here is a fresh load of the lane's
``orchestrator/src/orchestrator/merge_lane/durable_state.py::LaneDurableState``
from the same directory: at the registry and intake seams directly, and
through successive ``RestartScene`` lanes over one repository.
"""
from __future__ import annotations

import asyncio
from pathlib import Path

import pytest
from _merge_intake_fixtures import INTAKE_GIT, RecordingLifecycle

from orchestrator.event_store import EventStore
from orchestrator.git_ops import GitOps
from orchestrator.merge_lane.durable_state import BudgetKind, LaneDurableState
from orchestrator.merge_lane.halt import HaltState
from orchestrator.merge_lane.intake import MERGE_LANES
from orchestrator.merge_lane.intake_buffers import MergeIntake
from orchestrator.merge_lane.types import MergeBounceRegistry

pytestmark = [pytest.mark.asyncio, pytest.mark.medium]

BRANCH = 'task/591'


def _bounces(directory: Path) -> MergeBounceRegistry:
    return MergeBounceRegistry(LaneDurableState(directory).counters(BudgetKind.CONFLICT_BOUNCE))


def _intake(tmp_path: Path, bounce_registry: MergeBounceRegistry) -> MergeIntake:
    git_ops = GitOps(INTAKE_GIT, tmp_path)
    lifecycle = RecordingLifecycle()
    return MergeIntake(
        queue=asyncio.Queue(),
        lanes=MERGE_LANES,
        lifecycle=lifecycle.port(),
        halt=HaltState(MERGE_LANES, on_resume=lambda: None),
        admission_halted=lambda: False,
        merge_store=None,
        event_store=EventStore(db_path=tmp_path / 'intake.db', run_id='bounces'),
        escalation_queue=None,
        git_ops=lambda: git_ops,
        frozen_requests=lambda: (),
        frozen_prefix_tip=lambda sha: sha,
        retire_item=lifecycle.retire,
        assert_merger_owns=lambda structure: None,
        is_chain_reserved=lambda request_id: False,
        is_in_scan=lambda request_id: False,
        bounce_registry=bounce_registry,
    )


class TestConflictBouncesSurviveARestart:
    async def test_a_restarted_registry_counts_on_from_the_kept_bounces(
        self, tmp_path: Path,
    ) -> None:
        first = _bounces(tmp_path)
        first.record_bounce(BRANCH)
        first.record_bounce(BRANCH)

        restarted = _bounces(tmp_path)

        assert restarted.count(BRANCH) == 2
        assert restarted.record_bounce(BRANCH) == 3

    async def test_clearing_a_branch_is_durable(self, tmp_path: Path) -> None:
        first = _bounces(tmp_path)
        first.record_bounce(BRANCH)
        first.clear(BRANCH)

        assert _bounces(tmp_path).count(BRANCH) == 0

    async def test_the_intake_exposes_the_registry_it_was_given(self, tmp_path: Path) -> None:
        registry = _bounces(tmp_path / 'guards')

        intake = _intake(tmp_path, registry)

        assert intake.bounce_registry is registry

    async def test_a_registry_without_a_mapping_counts_in_memory(self) -> None:
        registry = MergeBounceRegistry()

        assert registry.record_bounce(BRANCH) == 1
        assert MergeBounceRegistry().count(BRANCH) == 0
