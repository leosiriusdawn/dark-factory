"""Cross-module drift guards: fused_memory status-vocab copies vs shared.task_statuses.

PRD `plans/task-status-authority-prd.md` (C1/C2, finding 6.4) mandates that the
duplicated status-set copies across fused_memory are deleted and re-imported
from ``shared.task_statuses`` — the single source of truth. The
task_interceptor re-export is pinned by object identity (``is``), so a local
literal that is equal by accident still fails. The task_filter consumers are
checked by behaviour over every ``TaskStatus`` member, so a new member that
lands in the wrong bucket fails without anyone editing this file.

This is the in-package equivalent of the skipped cross-package drift guard in
``shared/tests/test_task_statuses.py`` (that guard stays skipped pending the
omega2 orchestrator rewire and shared test-env sys.path wiring — both
fused_memory and shared are importable here today).
"""

from __future__ import annotations

import pytest
from shared.task_statuses import TERMINAL, TaskStatus

from fused_memory.middleware.task_interceptor import TERMINAL_STATUSES
from fused_memory.reconciliation.task_filter import (
    filter_task_tree,
    summarize_statuses,
)


def test_task_interceptor_terminal_matches_shared():
    """task_interceptor.TERMINAL_STATUSES must be shared.TERMINAL, not an equal copy."""
    assert TERMINAL_STATUSES == TERMINAL
    assert TERMINAL_STATUSES is TERMINAL


def _expected_bucket(status: TaskStatus) -> str:
    if status is TaskStatus.DONE:
        return 'done'
    if status is TaskStatus.CANCELLED:
        return 'cancelled'
    return 'active'


@pytest.mark.parametrize('status', list(TaskStatus), ids=lambda s: s.value)
def test_summarize_statuses_buckets_every_member(status: TaskStatus):
    """Every non-terminal member (infra-hold included) counts as active, never other."""
    result = summarize_statuses({'1': status.value})

    assert result['total'] == 1
    assert result[_expected_bucket(status)] == 1
    assert result['other'] == 0


@pytest.mark.parametrize('status', list(TaskStatus), ids=lambda s: s.value)
def test_filter_task_tree_places_every_non_terminal_member_in_active(status: TaskStatus):
    """Every non-terminal member (infra-hold included) lands in active_tasks, never other."""
    task_tree = {'tasks': [{'id': '7', 'status': status.value, 'title': 'T', 'dependencies': []}]}

    result = filter_task_tree(task_tree)

    expected_active = [] if status in TERMINAL else ['7']
    assert [task['id'] for task in result.active_tasks] == expected_active
    assert result.other_count == 0
