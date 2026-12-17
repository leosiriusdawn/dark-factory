"""Resolve a submitted queued-branch name to the QueuedBranch naming its real ref.

The probe order lives in ``shared/src/shared/branch_names.py::resolve_queued_ref``;
this module only pairs its answer into a :class:`QueuedBranch`.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Protocol

from shared.branch_names import resolve_queued_ref

from orchestrator.merge_lane.types import QueuedBranch

__all__ = ['BranchShaReader', 'ResolvedQueuedBranch', 'resolve_queued_branch']


class BranchShaReader(Protocol):
    """Reads a local branch's tip, ``None`` when the ref does not exist."""

    async def resolve_branch_sha(self, branch_name: str) -> str | None: ...


@dataclass(frozen=True)
class ResolvedQueuedBranch:
    """A submitted name's branch, and its tip (``None`` when no candidate ref exists)."""

    branch: QueuedBranch
    tip: str | None


async def resolve_queued_branch(
    raw: str, branch_prefix: str, refs: BranchShaReader,
) -> ResolvedQueuedBranch:
    """Resolve *raw* against the live refs: the canonical ref, else *raw* as-is.

    On a miss the branch is ``QueuedBranch.parse(raw, branch_prefix)`` with tip
    ``None``, so an absent ref keeps the shape callers already handle.
    """
    found = await resolve_queued_ref(raw, branch_prefix, refs.resolve_branch_sha)
    return ResolvedQueuedBranch(QueuedBranch.of_ref(found.ref, branch_prefix), found.sha)
