"""What the known-red book makes of an applied culprit scan.

plans/rotating-merge-test-schedule-prd.md §6.12 rows 1-2 and §7 row 23: in
``merge_known_red`` mode on, the checks the scan's root failed twice are armed
in the known-red book (source SCAN), no main-health probe runs for them, and a
release only those armed checks explain is not counted toward "released twice".
A check whose open entry a task of the scanned tree owns is never armed (K2, as
the control path refuses it).
Every other mode leaves the scan as task 11052 wrote it: the probe on a failing
root, and every release counted.
"""
from __future__ import annotations

import asyncio
import dataclasses
import logging
from collections.abc import Sequence
from dataclasses import dataclass

from shared.merge_evidence import Check

from orchestrator.merge_known_red_config import KnownRedMode
from orchestrator.merge_lane.culprit_scan import (
    CheckStatus,
    MemberVerdict,
    ScanInput,
    ScanVerdict,
    TreeRun,
    attribute,
)
from orchestrator.merge_lane.known_red import ArmSource, KnownRedBook
from orchestrator.merge_lane.known_red_arm import arm_confirmed
from orchestrator.merge_lane.root_control import ROOT_TREE, FileCheck, file_checks_of

logger = logging.getLogger(__name__)

__all__ = [
    'UNCHANGED',
    'ScanBookOutcome',
    'ScanRelease',
    'released_by_armed_only',
    'scan_book_outcome',
]


@dataclass(frozen=True)
class ScanRelease:
    """One release the book's armed checks alone explain, within the release cap (source SCAN)."""

    request_id: str
    release_count: int
    checks: tuple[FileCheck, ...]
    first_red_sha: str
    root_sha: str


@dataclass(frozen=True)
class ScanBookOutcome:
    """What the book made of one applied scan.

    *armed*: the scan's main_failed checks open in the book as collecting entries, the only kind a
    dispatch may cover (a file that does not collect is owned, never covered); *releases*: the members
    whose release those checks alone explain, within the release cap, in member order; *owned*: the
    scan's main_failed checks whose open entry a task of the scanned tree owns (KnownRedBook.owned_by).
    They are never armed, so a release they explain is counted, and they get no probe, as the control
    path gives an owned check none.
    """

    armed: frozenset[Check]
    releases: tuple[ScanRelease, ...]
    owned: frozenset[Check] = frozenset()

    @property
    def uncounted(self) -> frozenset[str]:
        """The members whose release is not counted toward "released twice"."""
        return frozenset(release.request_id for release in self.releases)

    def probes(self, verdict: ScanVerdict) -> bool:
        """The main-health probe runs when the root failed a check the book neither arms nor has an owner
        in the tree for."""
        return any(check not in self.armed and check not in self.owned for check in verdict.main_failed)


UNCHANGED = ScanBookOutcome(frozenset(), ())


async def scan_book_outcome(
    book: KnownRedBook | None, scan: ScanInput, runs: Sequence[TreeRun], verdict: ScanVerdict,
) -> ScanBookOutcome:
    """In mode on, arm the root's twice-failed main checks (source SCAN) and leave armed-only releases
    uncounted; UNCHANGED in every other mode, with no book, or when the book raises."""
    if book is None or book.settings.mode is not KnownRedMode.ON or not verdict.main_failed:
        return UNCHANGED
    try:
        return await _outcome(book, scan, runs, verdict)
    except asyncio.CancelledError:
        raise
    except Exception:
        logger.exception('merge scan %s: the known-red book raised; the scan applies unchanged', scan.observation_id)
        return UNCHANGED


async def _outcome(
    book: KnownRedBook, scan: ScanInput, runs: Sequence[TreeRun], verdict: ScanVerdict,
) -> ScanBookOutcome:
    mapped = _mapped_main_checks(scan, verdict)
    proven = _failed_twice_on_root(mapped, runs)
    if proven:
        await arm_confirmed(book, proven, scan.root_commit, source=ArmSource.SCAN)
    owned_files = book.owned_by(scan.tree_task_ids)
    open_checks = {entry.check: entry for entry in book.open() if entry.collects and entry.check not in owned_files}
    armed = {check: file_check for check, file_check in mapped.items() if file_check in open_checks}
    owned = frozenset(check for check, file_check in mapped.items() if file_check in owned_files)
    if not armed:
        return ScanBookOutcome(frozenset(), (), owned)
    first_red = open_checks[next(iter(armed.values()))].first_red_sha
    releases: list[ScanRelease] = []
    for rid in _in_member_order(scan, released_by_armed_only(scan, runs, verdict, frozenset(armed))):
        count = await book.note_release(rid)
        if count <= book.settings.release_cap:
            releases.append(ScanRelease(
                request_id=rid, release_count=count, checks=tuple(armed.values()), first_red_sha=first_red,
                root_sha=scan.root_commit,
            ))
    return ScanBookOutcome(frozenset(armed), tuple(releases), owned)


def _mapped_main_checks(scan: ScanInput, verdict: ScanVerdict) -> dict[Check, FileCheck]:
    """Each main_failed check that maps to one file, in main_failed order; an unmappable one is skipped."""
    mapped: dict[Check, FileCheck] = {}
    for check in verdict.main_failed:
        file_checks = file_checks_of((check,), scan.red_test_modules)
        if file_checks:
            mapped[check] = file_checks[0]
    return mapped


def _failed_twice_on_root(mapped: dict[Check, FileCheck], runs: Sequence[TreeRun]) -> tuple[FileCheck, ...]:
    """K1 from the scan's root run, keyed by the scan's own Check: FAIL in both the run and its confirm."""
    root = next((run for run in runs if run.tree == ROOT_TREE), None)
    if root is None:
        return ()
    return tuple(
        file_check for check, file_check in mapped.items()
        if root.statuses.get(check) is CheckStatus.FAIL and root.confirm.get(check) is CheckStatus.FAIL
    )


def _in_member_order(scan: ScanInput, request_ids: frozenset[str]) -> list[str]:
    return [m.request_id for m in scan.members if m.request_id in request_ids]


def released_by_armed_only(
    scan: ScanInput, runs: Sequence[TreeRun], verdict: ScanVerdict, armed: frozenset[Check],
) -> frozenset[str]:
    """The RELEASED members the scan would have CLEARED without its *armed* checks (and its dropped ones).

    The re-attribution goes through the engine's own ``attribute``, so the member
    rules keep one home; with no check left, a release is armed-only exactly when
    the scan was complete (task 12442's plan, design decision on armed-only releases).
    """
    released = [rid for rid, member in verdict.members.items() if member is MemberVerdict.RELEASED]
    if not armed or not released:
        return frozenset()
    rest = tuple(c for c in scan.checks if c not in armed and c not in verdict.dropped)
    if not rest:
        return frozenset(released) if scan.complete else frozenset()
    without = attribute(dataclasses.replace(scan, checks=rest), runs)
    return frozenset(rid for rid in released if without.members.get(rid) is MemberVerdict.CLEARED)
