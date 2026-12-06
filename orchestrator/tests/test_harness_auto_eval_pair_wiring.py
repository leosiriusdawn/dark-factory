"""The harness's wiring of ``orchestrator.auto_eval_pair.AutoEvalPairGate``.

The gate's rule is tested in test_auto_eval_pair.py over fake ports; this file
checks that the harness hands the scheduler a callback whose ports reach the
harness's own task reads, git reads and found_on_main stamp.
"""

from __future__ import annotations

from typing import Any
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from orchestrator.harness import Harness
from orchestrator.scheduler import SchedulerCallbacks

_ORIGINAL_ROW: dict[str, Any] = {
    'id': '2667', 'status': 'pending',
    'metadata': {'auto_eval_pair': '2700', 'optimistic_path': 'simple_task'},
}
_LANDED_REDO_ROW: dict[str, Any] = {
    'id': '2700', 'status': 'done',
    'metadata': {
        'auto_eval_redo': True, 'auto_eval_pair': '2667',
        'done_provenance': {'kind': 'merged', 'commit': '190e90693'},
    },
}


@pytest.mark.asyncio
async def test_pair_gate_closes_the_original_found_on_main_once_its_redo_merged(mock_orch_config) -> None:
    with (
        patch('orchestrator.harness.McpLifecycle'),
        patch('orchestrator.harness.Scheduler') as scheduler_cls,
        patch('orchestrator.harness.BriefingAssembler'),
    ):
        h = Harness(mock_orch_config)
    callbacks = scheduler_cls.call_args.kwargs['callbacks']
    assert isinstance(callbacks, SchedulerCallbacks)
    assert callbacks.auto_eval_pair_gate is not None

    scheduler = MagicMock()
    scheduler.get_task = AsyncMock(return_value=_LANDED_REDO_ROW)
    scheduler.mark_done = AsyncMock()
    scheduler.set_task_status = AsyncMock()
    h.scheduler = scheduler
    git = MagicMock()
    git.config.branch_prefix = 'task/'
    git.config.main_branch = 'main'
    git.resolve_branch_sha = AsyncMock(return_value=None)
    git.release_lane_for_terminal_task = AsyncMock()
    h.git_ops = git

    withheld = await callbacks.auto_eval_pair_gate(_ORIGINAL_ROW, {})

    assert withheld is True
    scheduler.get_task.assert_awaited_with('2700')
    scheduler.mark_done.assert_awaited_once()
    call = scheduler.mark_done.await_args
    assert call.args == ('2667',)
    assert call.kwargs['kind'] == 'found_on_main'
    assert call.kwargs['sha'] == '190e90693'
    assert '2700' in call.kwargs['note']
    git.resolve_branch_sha.assert_any_await('task/2667')
