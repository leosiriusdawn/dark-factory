"""The schedule's cross-host wire: the selection a runner decodes against its own worktree.

Contract: plans/rotating-merge-test-schedule-prd.md §6.4. The dispatcher plans once and sends a
``WireSelection``; each runner, local or remote, answers with a ``ScheduleReport`` through
``report_on_worktree``. Under 'log' the report is the only answer: nothing here hands a runner an
exclusion to apply. The bitmap codec is plan.py's; this module adds none of its own.
"""
from __future__ import annotations

import logging
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from orchestrator.merge_test_schedule.git_reads import GitCli
from orchestrator.merge_test_schedule.model import Mode
from orchestrator.merge_test_schedule.plan import (
    MergeTestSelection,
    ScheduleUnavailable,
    enumerate_test_files,
    excluded_bits,
    excluded_from_bits,
)

logger = logging.getLogger(__name__)

WIRE_MODES = frozenset({'log', 'on'})


@dataclass(frozen=True)
class WireSelection:
    mode: str
    enumeration_digest: str
    excluded_bits: str
    n_files: int

    def __post_init__(self) -> None:
        if self.mode not in WIRE_MODES:
            raise ValueError(f'WireSelection.mode must be one of {sorted(WIRE_MODES)}, not {self.mode!r}')

    def to_dict(self) -> dict[str, Any]:
        return {
            'mode': self.mode,
            'enumeration_digest': self.enumeration_digest,
            'excluded_bits': self.excluded_bits,
            'n_files': self.n_files,
        }

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> WireSelection:
        return cls(
            mode=str(data['mode']),
            enumeration_digest=str(data['enumeration_digest']),
            excluded_bits=str(data['excluded_bits']),
            n_files=int(data['n_files']),
        )


@dataclass(frozen=True)
class ScheduleReport:
    digest_matched: bool
    would_exclude: int

    def to_dict(self) -> dict[str, Any]:
        return {'digest_matched': self.digest_matched, 'would_exclude': self.would_exclude}

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> ScheduleReport:
        return cls(digest_matched=bool(data['digest_matched']), would_exclude=int(data['would_exclude']))


_UNMATCHED = ScheduleReport(digest_matched=False, would_exclude=0)


def encode(selection: MergeTestSelection, mode: Mode) -> WireSelection:
    return WireSelection(
        mode=mode.value,
        enumeration_digest=selection.enumeration_digest,
        excluded_bits=excluded_bits(selection),
        n_files=len(selection.decisions),
    )


def decode(wire: WireSelection, enumeration: Sequence[str]) -> frozenset[str] | ScheduleUnavailable:
    return excluded_from_bits(wire.excluded_bits, wire.enumeration_digest, enumeration)


def report(wire: WireSelection, enumeration: Sequence[str]) -> ScheduleReport:
    excluded = decode(wire, enumeration)
    if isinstance(excluded, ScheduleUnavailable):
        logger.warning('merge test schedule: selection does not decode here: %s', excluded.detail)
        return _UNMATCHED
    return ScheduleReport(digest_matched=True, would_exclude=len(excluded))


def report_on_worktree(wire: WireSelection, worktree: Path) -> ScheduleReport:
    """``report`` over the test files of *worktree*'s HEAD tree; synchronous, so call it off the loop thread."""
    entries = GitCli(worktree).tree_entries('HEAD')
    if entries is None:
        logger.warning('merge test schedule: could not list the tree of %s; the selection is unmatched', worktree)
        return _UNMATCHED
    return report(wire, enumerate_test_files(entries))
