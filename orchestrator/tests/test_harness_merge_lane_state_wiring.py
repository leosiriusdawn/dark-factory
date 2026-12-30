"""The harness builds its merge worker over the lane state kept under its project root (task 11061).

``Harness._start_merge_worker`` hands ``SpeculativeMergeWorker`` a
``orchestrator/src/orchestrator/merge_lane/durable_state.py::LaneDurableState``
rooted at ``config.project_root``, so a halt or budget the worker keeps is the
one the next process loads.  The lane-level restart behaviour itself is in
``test_merge_lane_budgets_survive_restart.py``.
"""
from __future__ import annotations

from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from orchestrator.harness import Harness
from orchestrator.merge_lane.durable_state import LaneDurableState
from orchestrator.merge_lane.halt import OPERATOR_TOOL_HOLDER, OperatorHalt

pytestmark = [pytest.mark.asyncio]


def _harness(mock_orch_config: Any) -> Harness:
    """A Harness over *mock_orch_config* with its heavy collaborators patched out."""
    mock_orch_config.max_concurrent_tasks = 2
    mock_orch_config.fused_memory.project_id = 'test'
    mock_orch_config.enabled_verify_runners = []
    with patch('orchestrator.harness.McpLifecycle'), \
         patch('orchestrator.harness.Scheduler'), \
         patch('orchestrator.harness.BriefingAssembler'):
        harness = Harness(mock_orch_config)
    harness.event_store = None
    harness.scheduler = MagicMock()
    return harness


class TestTheHarnessKeepsTheLaneStateUnderItsProjectRoot:
    async def test_the_worker_is_built_over_the_projects_store(
        self, mock_orch_config: Any, tmp_path: Path,
    ) -> None:
        harness = _harness(mock_orch_config)
        worker = MagicMock()
        worker.run = AsyncMock(return_value=None)
        with patch('orchestrator.harness.SpeculativeMergeWorker', return_value=worker) as worker_class, \
             patch('orchestrator.harness.enforce_merge_liveness_margin'), \
             patch('orchestrator.harness.enforce_persistent_worktree_serial_lane'), \
             patch('orchestrator.harness.StaleServiceRestartCoordinator'), \
             patch('orchestrator.harness.build_train_callback_factory', return_value=MagicMock()):
            await harness._start_merge_worker()

        halt = OperatorHalt('maintenance window', OPERATOR_TOOL_HOLDER, 123.0)
        worker_class.call_args.kwargs['durable_state'].operator_halt.save(halt)

        assert LaneDurableState.for_project(tmp_path).operator_halt.load() == halt
