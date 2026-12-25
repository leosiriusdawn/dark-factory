"""The revalidation brief's trigger framing and branch-touched parts (task 5732).

``orchestrator/src/orchestrator/agents/briefing.py::BriefingAssembler.build_revalidation_prompt``
serves two triggers: a requeue after a lock contention, and the growth of the
task's own work (``orchestrator/src/orchestrator/branch_growth.py``). This module
renders the parts that differ by trigger, plus the list of files the branch's
own work touched and the Action item that points at it.
"""
from __future__ import annotations

from orchestrator.branch_growth import BranchTouched, GrowthFiring

BRANCH_TOUCHED_HEADING = '## Files Touched On This Branch'

_REQUEUE_REASON = """\
You created a plan for this task in a prior session, but the task was requeued
because another task held locks on modules you need. That task has since merged
to main, so the files it touched may have changed."""

_BRANCH_TOUCHED_ACTION = (
    '\n   Bring it in line with the files touched on this branch, listed above,\n'
    '   via `update_plan_metadata(files=...)`.'
)


def revalidation_reason(growth: GrowthFiring | None) -> str:
    """Why this revalidation runs: the requeue paragraph, or the growth paragraph for *growth*."""
    if growth is None:
        return _REQUEUE_REASON
    return f"""\
This task's own work now carries {growth.branch_commits} commits, {growth.grown} more
than when an architect last reviewed this plan against it. A plan's `files` is
written once and drifts as a branch grows, so re-author the plan against the work
actually done on this branch and against main's movement below.

Growth-triggered revalidations are bounded, and this one was spent before you
were invoked. If the branch will keep growing well past its current length, call
`update_plan_metadata(request_growth_revalidation=True)` to ask for one more."""


def branch_touched_section(touched: BranchTouched | None) -> str:
    """The section listing every file the branch's own work touched; '' for None."""
    if touched is None:
        return ''
    if touched.unreadable_reason is not None:
        body = f'_The files this branch touched could not be read: {touched.unreadable_reason}_'
    elif not touched.files:
        body = '_This branch has touched no files yet._'
    else:
        body = '\n'.join(f'- `{path}`' for path in touched.files)
    return (
        f'{BRANCH_TOUCHED_HEADING}\n\n'
        'Compare these with your plan\'s `files`, and declare every touched path the '
        'plan does not cover.\n\n'
        f'{body}\n\n'
    )


def branch_touched_action(touched: BranchTouched | None) -> str:
    """The Action item pointing at the touched list; '' unless :func:`branch_touched_section` lists files."""
    if touched is None or touched.unreadable_reason is not None or not touched.files:
        return ''
    return _BRANCH_TOUCHED_ACTION
