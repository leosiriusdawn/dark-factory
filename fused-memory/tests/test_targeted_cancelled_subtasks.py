"""A cancelled task flags every non-terminal subtask for review, malformed statuses included."""

from unittest.mock import AsyncMock

import pytest
import pytest_asyncio
from shared.task_statuses import TERMINAL, TaskStatus

from fused_memory.config.schema import FusedMemoryConfig, ReconciliationConfig
from fused_memory.recon_state.journal import ReconciliationJournal
from fused_memory.reconciliation.targeted import TargetedReconciler


@pytest_asyncio.fixture
async def reconciler(tmp_path):
    journal = ReconciliationJournal(tmp_path / 'targeted_cancelled_subtasks')
    await journal.initialize()
    taskmaster = AsyncMock()
    taskmaster.get_tasks = AsyncMock(return_value={'tasks': []})
    event_buffer = AsyncMock()
    event_buffer.is_full_recon_active = AsyncMock(return_value=False)
    event_buffer.instance_id = 'mock-buffer-instance'
    config = FusedMemoryConfig(
        reconciliation=ReconciliationConfig(enabled=True, explore_codebase_root='/tmp/test'),
    )
    yield TargetedReconciler(
        AsyncMock(), taskmaster, journal, config, event_buffer, usage_gate=None,
    )
    await journal.close()


async def _flagged_subtask_ids(reconciler: TargetedReconciler, subtask_status: object) -> list:
    result = await reconciler.reconcile_task(
        task_id='1', transition='cancelled', project_id='test-project', project_root='/tmp/test',
        task_before={
            'id': '1', 'title': 'Cancelled', 'status': 'in-progress',
            'subtasks': [{'id': '1.1', 'status': subtask_status, 'title': 'Sub'}],
        },
    )
    review = [a for a in result.get('actions', []) if a['type'] == 'subtasks_need_review']
    return [sid for action in review for sid in action['subtask_ids']]


@pytest.mark.asyncio
@pytest.mark.parametrize('status', list(TaskStatus), ids=lambda s: s.value)
async def test_every_status_member_is_flagged_unless_terminal(reconciler, status):
    flagged = await _flagged_subtask_ids(reconciler, status.value)

    assert flagged == ([] if status in TERMINAL else ['1.1'])


@pytest.mark.asyncio
@pytest.mark.parametrize('status', [['done'], {'status': 'done'}, None, 7], ids=repr)
async def test_a_malformed_status_counts_as_active(reconciler, status):
    assert await _flagged_subtask_ids(reconciler, status) == ['1.1']
