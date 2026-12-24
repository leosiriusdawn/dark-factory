"""A verify's pass over a known red: the cover a dispatch may subtract, and what its landing does with the book.

Contract: plans/rotating-merge-test-schedule-prd.md §6.7 and §6.13 (K2). One cover is taken per
post-merge verify call and handed alike to the local runner, the remote spec and the cross-check
trust anchor, so no two of them judge a known red differently. A pass over a known red re-reads its
cover before its advance (K6), and a landing clears the entries its verdict reported passing (K7).
"""
from __future__ import annotations

import asyncio
import logging
from collections.abc import Collection
from dataclasses import dataclass
from pathlib import Path

from shared.git_async import run_git

from orchestrator.known_red_wire import CoveredCheck, WireCover
from orchestrator.merge_known_red_config import KnownRedMode
from orchestrator.merge_lane.known_red import Cover
from orchestrator.merge_lane.known_red_arm import KnownRedHandles
from orchestrator.merge_lane.root_control import FileCheck
from orchestrator.verify import VerifyResult
from orchestrator.verify_known_red import reported_modules, spellings

logger = logging.getLogger(__name__)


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


def unowned_ids(handles: KnownRedHandles | None, ids: frozenset[str], *, mode: KnownRedMode) -> frozenset[str]:
    """*ids* less the checks the book holds open: in mode on, a red with an owner does not withhold a partial pass.

    Outside mode on nothing clears at a landing, so an open entry exempts nothing.
    """
    if handles is None or mode is not KnownRedMode.ON:
        return ids
    owned = {spelled for entry in handles.book.open() for spelled in spellings(entry.check.covered)}
    return ids - owned


@dataclass(frozen=True)
class KnownRedVerdict:
    """What a passed verify says about the known-red book, kept for its landing (PRD §6.7, K6 and K7).

    *cover* is the cover its dispatch handed the runner. *reported_modules* are the modules whose
    test leg ran and wrote a report, *excluded* the files the schedule left out, and *failing* the
    ``(module, test_id)`` of every id still failing plus every check subtracted, so that a check the
    verify passed over never clears.
    """

    cover: Cover
    tested_commit: str
    reported_modules: frozenset[str]
    excluded: frozenset[str]
    failing: frozenset[tuple[str | None, str]]
    subtracted: frozenset[CoveredCheck]


def _module_key(prefix: str | None) -> str | None:
    return (prefix or '').strip('/') or None


def verdict_of(result: VerifyResult, tested_commit: str) -> KnownRedVerdict | None:
    """*result*'s known-red verdict on *tested_commit*; None when its dispatch carried no cover (mode not on)."""
    wired = result.known_red_cover
    if wired is None:
        return None
    selection = None if result.schedule_dispatch is None else result.schedule_dispatch.selection
    remaining = {
        (_module_key(prefix), test_id)
        for prefix, ids in (result.failing_test_ids_by_module or {}).items() for test_id in ids
    }
    subtracted = frozenset(result.over_known_red)
    return KnownRedVerdict(
        cover=Cover(root_sha=wired.root_sha, checks=tuple(FileCheck.of_covered(check) for check in wired.checks)),
        tested_commit=tested_commit,
        reported_modules=reported_modules(result),
        excluded=frozenset() if selection is None else selection.excluded,
        failing=frozenset(remaining | {(_module_key(check.module), check.test_id) for check in subtracted}),
        subtracted=subtracted,
    )


def cover_holds(handles: KnownRedHandles | None, verdict: KnownRedVerdict | None) -> bool:
    """K6: whether every check a pass passed over is still open; True when it passed over nothing.

    Only the passed-over checks are re-read: an entry of the cover the tree passed on its own may clear.
    """
    if handles is None or verdict is None or not verdict.subtracted:
        return True
    passed_over = tuple(map(FileCheck.of_covered, verdict.subtracted))
    return handles.book.still_covers(Cover(root_sha=verdict.cover.root_sha, checks=passed_over))


def _still_failing(check: FileCheck, verdict: KnownRedVerdict) -> bool:
    """Whether *verdict* still fails *check* under its module, by any spelling of its id."""
    module = _module_key(check.module)
    return any((module, spelled) in verdict.failing for spelled in spellings(check.covered))


async def _present_files(repo: Path, sha: str, files: Collection[str]) -> frozenset[str]:
    """Which of *files* are in *sha*'s tree: one ``git ls-tree``."""
    result = await run_git(['git', 'ls-tree', '-r', '--name-only', sha, '--', *sorted(files)], cwd=repo)
    if not result.ok:
        raise RuntimeError(f'git ls-tree {sha} failed (rc={result.returncode}): {result.stderr.strip()}')
    return frozenset(result.stdout.splitlines())


async def clear_at_landing(
    handles: KnownRedHandles | None,
    verdict: KnownRedVerdict | None,
    *,
    repo: Path,
    moved_sha: str,
    walk_completed: bool,
) -> None:
    """K7: clear the open entries *verdict* reports passing, once its own tested commit is main.

    Nothing clears unless the walk completed and *moved_sha* is the commit the verdict tested. A
    reported file gone from *moved_sha*'s tree clears as ABSENT_AT_LANDING. Never raises.
    """
    if handles is None or verdict is None or not walk_completed or moved_sha != verdict.tested_commit:
        return
    try:
        book = handles.book
        open_entries = book.open()
        reported = frozenset(
            entry.check.file for entry in open_entries
            if _module_key(entry.check.module) in verdict.reported_modules and entry.check.file not in verdict.excluded
        )
        if not reported:
            return
        still_failing = frozenset(entry.check for entry in open_entries if _still_failing(entry.check, verdict))
        absent = reported - await _present_files(repo, moved_sha, reported)
        await book.note_moved(moved_sha, reported_files=reported, still_failing=still_failing, absent_files=absent)
    except asyncio.CancelledError:
        raise
    except Exception:
        logger.warning('known-red: clearing at the landing of %s failed; the book is unchanged', moved_sha, exc_info=True)
