"""``Harness.ensure_main_fix_task``: the escalation tool's delegate files through the merge worker's filer.

Task 8795.  escalation/tests/test_ensure_main_fix_task.py drives the server
tool over a duck-typed harness, so only this file fails when the real
delegate is renamed, changes signature, or stops reaching the filer that the
merge worker shares with every workflow.

This file imports no ``orchestrator.merge_lane`` or ``orchestrator.git_ops``
module, so the merge-lane ratchet (``scripts/merge_lane_metrics.py``) does not
measure it.
"""

from __future__ import annotations

from pathlib import Path
from unittest.mock import MagicMock, patch

import pytest
from _startup_harness import harness_with_real_merge_worker, merge_lane_harness_factory
from escalation.models import Escalation, MainFixTaskRefusal
from test_main_health_fix_owner import FakeTaskStore

from orchestrator.harness import Harness
from orchestrator.main_health_fix_owner import SIGNATURE_KEY, FixSpawnContext, MainBreak

pytestmark = pytest.mark.medium

_CATEGORY = 'test_failure'
_CAUSE_HINT = 'tests/x.py::test_y'


def _confirmed_break_escalation() -> Escalation:
    return Escalation(
        id='esc-42-1',
        task_id='42',
        agent_role='orchestrator',
        severity='blocking',
        category='post_merge_verify',
        summary='post-merge verify failed',
        detail='Post-merge verify failed: tests/x.py::test_y',
        verify_failure={'category': _CATEGORY, 'cause_hint': _CAUSE_HINT},
    )


def _scheduler_over(store: FakeTaskStore) -> MagicMock:
    """A scheduler double whose task-store seam is *store*."""
    scheduler = MagicMock()
    scheduler.dispatch_tool = store.dispatch_tool
    scheduler.submit_task = store.submit_task
    scheduler.grant_main_health_fix_precedence = store.grant_main_health_fix_precedence
    return scheduler


@pytest.mark.asyncio
async def test_without_a_merge_worker_the_delegate_refuses_for_want_of_a_task_store(mock_orch_config):
    with (
        patch('orchestrator.harness.McpLifecycle'),
        patch('orchestrator.harness.OverrideStore'),
        patch('orchestrator.harness.Scheduler'),
        patch('orchestrator.harness.BriefingAssembler'),
    ):
        harness = Harness(mock_orch_config)

    answer = await harness.ensure_main_fix_task(_confirmed_break_escalation())

    assert answer['ensured'] is False
    assert answer['reason'] == MainFixTaskRefusal.NO_TASK_STORE.value


@pytest.mark.asyncio
async def test_with_a_merge_worker_the_delegate_files_then_adopts_through_its_filer(tmp_path: Path):
    store = FakeTaskStore()
    harness = await harness_with_real_merge_worker(
        merge_lane_harness_factory(tmp_path), _scheduler_over(store),
    )
    signature = MainBreak(_CATEGORY, _CAUSE_HINT, '').signature

    filed = await harness.ensure_main_fix_task(_confirmed_break_escalation())
    adopted = await harness.ensure_main_fix_task(_confirmed_break_escalation())

    assert filed == {'ensured': True, 'task_id': filed['task_id'], 'filed': True, 'signature': signature}
    assert adopted == {**filed, 'filed': False}
    [arguments] = store.submits
    assert arguments['project_root'] == str(harness.config.project_root)
    assert arguments['metadata'][SIGNATURE_KEY] == signature
    assert arguments['metadata']['spawn_context'] == FixSpawnContext.STEWARD.value
    assert arguments['metadata']['main_health_escalation_id'] == 'esc-42-1'
