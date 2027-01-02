"""Public reads more than one merge-lane scene makes of its outcome.

What main's first-parent history landed, read from the scene's own tmp
repo, and how many dispatches the lane parked behind an undecided chain
build, read from ``snapshot()``.
"""

from __future__ import annotations

from pathlib import Path

from _stacked_repo import git

from orchestrator.merge_lane import MergeLane
from orchestrator.merge_lane.pipeline_items import AnchorPending


async def landed_task_files(repo: Path) -> list[str]:
    """The task files main's first-parent history in *repo* added, oldest first."""
    landed: list[str] = []
    log = await git(repo, 'log', '--first-parent', '--reverse', '--format=%H', 'main')
    for sha in log.split()[1:]:
        names = await git(repo, 'diff', '--name-only', '--diff-filter=A', f'{sha}^1', sha)
        landed.extend(n.removesuffix('.txt') for n in names.split() if n.endswith('.txt'))
    return landed


def parked_behind_a_build(lane: MergeLane) -> int:
    """How many of *lane*'s dispatches parked behind an undecided chain build (task 12569)."""
    return lane.snapshot()['parked_dispatches'][AnchorPending.reason]
