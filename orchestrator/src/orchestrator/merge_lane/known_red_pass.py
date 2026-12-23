"""A verify's pass over a known red: the cover a dispatch may subtract, as the book holds it and as a runner sees it.

Contract: plans/rotating-merge-test-schedule-prd.md §6.7 and §6.13 (K2). One cover is taken per
post-merge verify call and handed alike to the local runner, the remote spec and the cross-check
trust anchor, so no two of them judge a known red differently.
"""
from __future__ import annotations

from collections.abc import Collection

from orchestrator.known_red_wire import WireCover
from orchestrator.merge_known_red_config import KnownRedMode
from orchestrator.merge_lane.known_red import Cover
from orchestrator.merge_lane.known_red_arm import KnownRedHandles
from orchestrator.merge_lane.root_control import FileCheck


async def dispatch_cover(
    handles: KnownRedHandles | None, *, mode: KnownRedMode, root: str | None, member_task_ids: Collection[str],
) -> Cover | None:
    """What a verify of a tree on *root* may subtract; None outside mode on, without a book or without a root.

    The book answers synchronously, so the ancestry of each open entry's first red against
    *root* is learned first.
    """
    if handles is None or mode is not KnownRedMode.ON or root is None:
        return None
    await handles.prefetch([(entry.first_red_sha, root) for entry in handles.book.open()])
    return handles.book.cover_for(root, member_task_ids=member_task_ids)


def wire_cover(cover: Cover) -> WireCover:
    """*cover* as a runner, local or remote, receives it."""
    return WireCover(root_sha=cover.root_sha, checks=tuple(check.covered for check in cover.checks))


def _id_forms(check: FileCheck) -> tuple[str, str]:
    """*check*'s id as its module reports it and as the repo names it: a main baseline may hold either."""
    _, sep, name = check.test_id.partition('::')
    return check.test_id, f'{check.file}{sep}{name}'


def unowned_ids(handles: KnownRedHandles | None, ids: frozenset[str]) -> frozenset[str]:
    """*ids* less the checks the book holds open: a red with an owner does not withhold a partial pass."""
    if handles is None:
        return ids
    owned = {form for entry in handles.book.open() for form in _id_forms(entry.check)}
    return ids - owned
