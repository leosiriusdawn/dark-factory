"""Builders for cancel-with-children tests: one child row, one parent's view, one eval worktree.

The escalation and orchestrator suites both build these α shapes
(``shared/src/shared/cancel_dispositions.py``), and neither can import the other's test
tree, so the one builder lives here in the shipped ``shared`` package, beside
:mod:`shared.testing_mcp_stub`.
"""

from __future__ import annotations

from shared.cancel_dispositions import CancelChildrenView, ChildRelation, ChildRow
from shared.task_statuses import TaskStatus

__all__ = ['EVAL_WORKTREE', 'PROJECT', 'child_row', 'family_view']

PROJECT = 'dark_factory'

EVAL_WORKTREE = '/home/leo/src/dark-factory-eval-worktrees/shadow_5383_01JCELL/run-c2fbbe84'
"""A worktree shared.eval_lane.eval_lane_provenance reads as the eval lane's."""


def child_row(
    task_id: int,
    *,
    project_id: str = PROJECT,
    title: str | None = None,
    status: TaskStatus = TaskStatus.PENDING,
    relation: ChildRelation = ChildRelation.DEPENDENT,
    named_superseder: bool = False,
) -> ChildRow:
    """A live child row with no declared files, no superseder edge and no children."""
    return ChildRow(
        id=task_id,
        project_id=project_id,
        title=f'child {task_id}' if title is None else title,
        status=status,
        relation=relation,
        declared_files_total=0,
        declared_files_missing_from_main=(),
        declared_files_missing_from_main_total=0,
        depends_on_superseder=False,
        named_superseder=named_superseder,
        has_live_children=False,
    )


def family_view(
    task_id: int,
    *rows: ChildRow,
    status: TaskStatus = TaskStatus.BLOCKED,
    enforce: bool = True,
    superseded_by: tuple[int, ...] = (),
) -> CancelChildrenView:
    """Task *task_id*'s get_cancel_children view listing *rows* as its live children."""
    return CancelChildrenView(
        task_id=task_id,
        project_id=PROJECT,
        status=status,
        children=rows,
        superseded_by=superseded_by,
        external_dependents_checked=True,
        enforce=enforce,
    )
