"""The schedule readout's sections and turn-on marks (task 12430; plans/rotating-merge-test-schedule-prd.md §6.5).

Each section is a pure function of the evidence readout_sources.py read, returning one Section: its lines for
the text readout and its value for --json, both None when no producer has written what it measures. A mark
is judged from the value of the function that prints its section, so a mark and its section cannot disagree.
"""
from __future__ import annotations

from collections import Counter
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Any

from orchestrator.merge_test_schedule.model import ModelFit
from orchestrator.merge_test_schedule.readout_sources import (
    MarkEvidence,
    ReadoutEvidence,
    ReadoutReadError,
    ReadWindow,
    ScheduleBlock,
    read_mark_evidence,
    read_readout_evidence,
)

__all__ = [
    'PASS_MARKS',
    'DispatchShare',
    'PassMarks',
    'ReadWindow',
    'ReadoutReadError',
    'Section',
    'dispatch_shares',
    'dispatches',
    'read_mark_evidence',
    'read_readout_evidence',
    'readout_sections',
]


@dataclass(frozen=True)
class Section:
    """One readout section; *lines* and *value* are None when no producer has written what it measures."""

    key: str
    title: str
    rule: str
    lines: tuple[str, ...] | None
    value: Any


@dataclass(frozen=True)
class PassMarks:
    """The turn-on thresholds (PRD §3.1, §6.5): the one home every section and mark prints them from."""

    would_leaks_per_100_landings: float = 1.5
    bound_breaches: int = 0
    unavailable_share: float = 0.01
    replay_saving_factor: float = 0.5
    unowned_subset_failures: int = 0


PASS_MARKS = PassMarks()


def _share(part: float, whole: float) -> float | None:
    return None if whole <= 0 else part / whole


def _fmt(share: float | None) -> str:
    return 'n/a' if share is None else f'{share:.4f}'


def _met(met: bool) -> str:
    return 'met' if met else 'not met'


def dispatches(blocks: Sequence[ScheduleBlock]) -> tuple[ScheduleBlock, ...]:
    """Each dispatch once, by run key: a retry or a second runner's row repeats its dispatch's block."""
    seen: dict[str, ScheduleBlock] = {}
    for block in blocks:
        seen.setdefault(block.run_key, block)
    return tuple(seen.values())


@dataclass(frozen=True)
class DispatchShare:
    """One planned dispatch priced by its own fit: the seconds it ran against that fit's full run U."""

    block: ScheduleBlock
    run_seconds: float
    full_run_seconds: float

    @property
    def left_out_share(self) -> float:
        """The share of a full run the plan would have left out."""
        return 1 - self.run_seconds / self.full_run_seconds


def dispatch_shares(
    planned: Sequence[ScheduleBlock], fits: Mapping[int, ModelFit],
) -> tuple[tuple[DispatchShare, ...], int]:
    """The planned dispatches whose fit is stored, priced, and the count of those whose fit is not."""
    shares = []
    missing = 0
    for block in planned:
        fit = None if block.fit_id is None else fits.get(block.fit_id)
        if fit is None or fit.full_run_seconds <= 0:
            missing += 1
            continue
        shares.append(DispatchShare(block=block, run_seconds=block.run_seconds, full_run_seconds=fit.full_run_seconds))
    return tuple(shares), missing


def _planned(evidence: MarkEvidence) -> tuple[ScheduleBlock, ...]:
    return tuple(block for block in dispatches(evidence.blocks) if block.planned)


def share_of_test_seconds(evidence: MarkEvidence) -> Section:
    """Section 1: the share of test-seconds each run reason ran, and the share saved, by members."""
    window = evidence.window.text()
    rule = (
        f'planned schedule blocks of merge_verify rows in {window}; each dispatch once by run_key; '
        'a share divides by the full run U of the fit the dispatch planned with (its fit_id)'
    )
    title = '1. Share of test-seconds by reason and by number of members'
    planned = _planned(evidence)
    if not planned:
        return Section('test_seconds_share', title, rule, None, None)
    shares, missing = dispatch_shares(planned, evidence.fits)
    total_u = sum(share.full_run_seconds for share in shares)
    run = sum(share.run_seconds for share in shares)
    by_reason: dict[str, float] = {}
    for share in shares:
        for reason, entry in share.block.by_reason.items():
            by_reason[reason] = by_reason.get(reason, 0.0) + entry.seconds
    members: dict[int, list[DispatchShare]] = {}
    for share in shares:
        members.setdefault(share.block.new_members or 0, []).append(share)
    by_members = {
        str(count): {
            'dispatches': len(group),
            'run_share': _share(sum(s.run_seconds for s in group), sum(s.full_run_seconds for s in group)),
        }
        for count, group in sorted(members.items())
    }
    saved = None if total_u <= 0 else 1 - run / total_u
    value = {
        'dispatches': len(shares),
        'fit_missing': missing,
        'full_run_seconds': total_u,
        'run_seconds': run,
        'saved_share': saved,
        'by_reason': {reason: _share(seconds, total_u) for reason, seconds in sorted(by_reason.items())},
        'by_new_members': by_members,
    }
    lines = [
        f'dispatches with a stored fit: {len(shares)}; fit not stored, left out of the shares: {missing}',
        f'share saved: {_fmt(saved)} (1 - {run:.1f} run / {total_u:.1f} full-run test-seconds)',
        *(f'  ran for {reason}: {_fmt(share)}' for reason, share in value['by_reason'].items()),
        *(
            f'  new_members={count}: run share {_fmt(group["run_share"])} over {group["dispatches"]} dispatches'
            for count, group in by_members.items()
        ),
    ]
    return Section('test_seconds_share', title, rule, tuple(lines), value)


def price_of_the_bound(evidence: MarkEvidence) -> Section:
    """Section 6: what running bound-due files cost beyond their value, as a share of the full runs."""
    window = evidence.window.text()
    rule = (
        f'planned dispatches in {window} with a stored fit, each once by run_key; '
        'the deficit is the sum of bound_deficit_seconds, its share divides by the sum of each fit\'s U'
    )
    title = '6. Price of the bound'
    planned = _planned(evidence)
    if not planned:
        return Section('bound_price', title, rule, None, None)
    shares, _missing = dispatch_shares(planned, evidence.fits)
    total_u = sum(share.full_run_seconds for share in shares)
    deficit = sum(share.block.bound_deficit_seconds for share in shares)
    bound_files = sum(entry.files for share in shares for reason, entry in share.block.by_reason.items() if reason == 'bound')
    value = {
        'dispatches': len(shares),
        'deficit_seconds': deficit,
        'share': _share(deficit, total_u),
        'bound_files': bound_files,
    }
    lines = (
        f'bound deficit: {deficit:.1f} test-seconds over {len(shares)} dispatches, share {_fmt(value["share"])}',
        f'files run because the bound was due: {bound_files}',
    )
    return Section('bound_price', title, rule, lines, value)


def unavailable_plans(evidence: MarkEvidence, marks: PassMarks = PASS_MARKS) -> Section:
    """Section 8: the dispatches the schedule could not plan, over all dispatches, by reason."""
    window = evidence.window.text()
    rule = f'schedule blocks of merge_verify rows in {window}; each dispatch once by run_key, planned or unavailable'
    title = '8. Unavailable plans'
    every = dispatches(evidence.blocks)
    if not every:
        return Section('unavailable', title, rule, None, None)
    reasons = Counter(block.reason or 'unknown' for block in every if not block.planned)
    unavailable = sum(reasons.values())
    share = unavailable / len(every)
    met = share < marks.unavailable_share
    mark_text = f'under {marks.unavailable_share:.0%}'
    value = {
        'dispatches': len(every),
        'unavailable': unavailable,
        'share': share,
        'by_reason': {reason: {'count': n, 'share': n / len(every)} for reason, n in sorted(reasons.items())},
        'pass_mark': mark_text,
        'met': met,
    }
    lines = (
        f'unavailable: {unavailable} of {len(every)} dispatches, share {_fmt(share)}',
        *(f'  {reason}: {entry["count"]} ({_fmt(entry["share"])})' for reason, entry in value['by_reason'].items()),
        f'pass mark: {mark_text}: {_met(met)}',
    )
    return Section('unavailable', title, rule, lines, value)


def remote_digests(evidence: MarkEvidence) -> Section:
    """Section 9: whether remote runners decoded the same enumeration the lane planned (digest_matched)."""
    window = evidence.window.text()
    rule = (
        f'planned dispatches in {window} whose row ran on a remote runner, each once by run_key; '
        'a dispatch with no remote_report is counted apart'
    )
    title = '9. Remote digests'
    remote = [block for block in _planned(evidence) if block.remote]
    if not remote:
        return Section('remote_digests', title, rule, None, None)
    reported = [block for block in remote if block.remote_report is not None]
    matched = sum(1 for block in reported if block.digest_matched)
    value = {
        'remote_planned': len(remote),
        'with_report': len(reported),
        'matched': matched,
        'matched_share': _share(matched, len(reported)),
        'no_report': len(remote) - len(reported),
    }
    lines = (
        f'remote planned dispatches: {len(remote)}; with a report: {len(reported)}; no report: {value["no_report"]}',
        f'digest matched: {matched} of {len(reported)}, share {_fmt(value["matched_share"])}',
    )
    return Section('remote_digests', title, rule, lines, value)


def readout_sections(evidence: ReadoutEvidence) -> tuple[Section, ...]:
    """Every section, in the readout's order."""
    marks = evidence.marks
    return (
        share_of_test_seconds(marks),
        price_of_the_bound(marks),
        unavailable_plans(marks),
        remote_digests(marks),
    )
