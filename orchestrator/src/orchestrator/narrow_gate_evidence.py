"""The evidence a narrow merge gate needs before a remote host's verdict on it counts (task 14033).

Two refusals, one per side of the wire (docs/narrow-merge-gate.md):

- :func:`worktree_miss` is the remote host's own check of its checkout before it runs a narrow
  plan: the checkout is the commit it was sent, and every file the plan scopes to is there.
  Incident 83336a32 (a 0 ms pass on a clobbered worktree) is a host-local hazard, so the host that
  runs the plan applies ``verify.py::narrow_merge_gate_decision``'s checks to its own checkout.
"""
from __future__ import annotations

import asyncio
from pathlib import Path

from orchestrator.narrow_gate_delta import read_head
from orchestrator.verify_plan import VerifyPlan

_NODE_ID_SEPARATOR = '::'


async def worktree_miss(worktree: Path, merge_sha: str, plan: VerifyPlan) -> str | None:
    """Why *worktree* cannot run *plan* as the narrow gate of *merge_sha*; None when it can."""
    head = await read_head(worktree)
    if head != merge_sha:
        return f'checkout HEAD is {head or "unreadable"}, not the merge {merge_sha}'
    absent = await asyncio.to_thread(_absent_targets, worktree, plan)
    if absent:
        return f'planned target(s) absent from the checkout: {", ".join(absent)}'
    return None


def _absent_targets(worktree: Path, plan: VerifyPlan) -> list[str]:
    targets = dict.fromkeys(
        target.split(_NODE_ID_SEPARATOR, 1)[0] for run in plan.runs for target in run.scoped_targets
    )
    return [target for target in targets if not (worktree / target).is_file()]
