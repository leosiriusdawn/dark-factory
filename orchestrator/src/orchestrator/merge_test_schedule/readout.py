"""The schedule readout's sections and turn-on marks (task 12430; plans/rotating-merge-test-schedule-prd.md §6.5).

Each section is a pure function of the evidence readout_sources.py read, returning one Section: its lines for
the text readout and its value for --json, both None when no producer has written what it measures. A
mark-bearing section also returns a MarkFigure per mark it prints, and mark_verdicts reads only those, so a mark
and its section cannot disagree. Each threshold's text has one home, its PassMarks method. The reads
themselves are readout_sources.py's; this module only computes.
"""
from __future__ import annotations

import posixpath
import statistics
from collections import Counter
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime
from enum import StrEnum
from typing import Any

from orchestrator.merge_test_schedule.leaks import LeakRow
from orchestrator.merge_test_schedule.model import PRICED_CLASSES, Mode, ModelFit, RunReason
from orchestrator.merge_test_schedule.negative_value import LIST_CAP, NegativeValueEntry
from orchestrator.merge_test_schedule.plan import ScheduleUnavailable, is_bound_due, uncovered_moves
from orchestrator.merge_test_schedule.readout_sources import (
    MarkEvidence,
    ReadoutEvidence,
    ScheduleBlock,
)
from orchestrator.merge_test_schedule.replay import ReplayRecord
from orchestrator.merge_test_schedule.state import MainMove, WouldLeakRow

__all__ = [
    'PASS_MARKS',
    'DispatchShare',
    'MarkFigure',
    'MarkOutcome',
    'MarkVerdict',
    'PassMarks',
    'Section',
    'dispatch_shares',
    'dispatches',
    'mark_verdicts',
    'readout_sections',
]


@dataclass(frozen=True)
class MarkFigure:
    """What one turn-on mark reads off the section that prints it: its measured text, None when no producer has
    written the figure, and whether it is met."""

    key: str
    measured: str | None
    met: bool


@dataclass(frozen=True)
class Section:
    """One readout section; *lines* and *value* are None when no producer has written what it measures.

    *figures* holds one MarkFigure per turn-on mark the section prints, none when it measured nothing.
    """

    key: str
    title: str
    rule: str
    lines: tuple[str, ...] | None
    value: Any
    figures: tuple[MarkFigure, ...] = ()


@dataclass(frozen=True)
class PassMarks:
    """The turn-on thresholds (PRD §3.1, §6.5), and each threshold's text: the one home every section and mark
    prints them from."""

    would_leaks_per_100_landings: float = 1.5
    bound_breaches: int = 0
    unavailable_share: float = 0.01
    replay_saving_factor: float = 0.5
    unowned_subset_failures: int = 0

    def would_leaks_text(self) -> str:
        return f'at most {self.would_leaks_per_100_landings:g} per 100 landings'

    def bound_text(self) -> str:
        return 'none' if self.bound_breaches == 0 else f'at most {self.bound_breaches}'

    def unavailable_text(self) -> str:
        return f'under {self.unavailable_share:.0%}'

    def replay_time_text(self) -> str:
        return f'sum of replay wall at most sum of (1 - {self.replay_saving_factor:g} x share left out) x plain-pass wall'

    def subset_failures_text(self) -> str:
        return f'at most {self.unowned_subset_failures} unowned failing ids, none hidden'


PASS_MARKS = PassMarks()


#: What a measure prints when nothing it reads has been written; the script prints it for a section too.
NO_PRODUCER = 'no producer has written here'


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
    by_reason: dict[RunReason, float] = {}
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
        'by_reason': {reason.value: _share(seconds, total_u) for reason, seconds in sorted(by_reason.items())},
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
    bound_files = sum(entry.files for share in shares for reason, entry in share.block.by_reason.items() if reason is RunReason.BOUND)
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
    mark_text = marks.unavailable_text()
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
    figure = MarkFigure('unavailable', f'share {_fmt(share)}', met)
    return Section('unavailable', title, rule, lines, value, (figure,))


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


def _log_planned(evidence: MarkEvidence) -> tuple[ScheduleBlock, ...]:
    """The window's planned log-mode dispatches, oldest first: the dispatches record-only measures."""
    return tuple(
        sorted((block for block in _planned(evidence) if block.mode == Mode.LOG.value), key=lambda b: b.timestamp)
    )


@dataclass(frozen=True)
class Catches:
    """The window's would-leaks counted as catches: the rows with joined_to null (PRD §6.5)."""

    rows: tuple[WouldLeakRow, ...]
    joined: int
    untimed: int

    @property
    def settled(self) -> tuple[WouldLeakRow, ...]:
        return tuple(row for row in self.rows if row.settled)


def catches(evidence: MarkEvidence) -> Catches:
    """The one count of catches that section 2, section 4, the stop measure and mark 1 all read."""
    return Catches(
        rows=tuple(row for row in evidence.would_leaks if row.joined_to is None),
        joined=sum(1 for row in evidence.would_leaks if row.joined_to is not None),
        untimed=evidence.untimed_would_leaks,
    )


@dataclass(frozen=True)
class Delay:
    """How long a would-leak's file would have stayed out: None until the dispatch that runs it has come."""

    verifies: int | None
    hours: float | None
    #: The dispatches after the red so far, which a delay not yet reached is at least.
    verifies_so_far: int


def _bound_moment(row: WouldLeakRow, moves: Sequence[MainMove], bound: int) -> datetime | None:
    """When the moves since the red first make the file bound due, counting its uncovered moves from zero."""
    assert row.observed_at is not None
    keys: list[str | None] = []
    for move in moves:
        if move.moved_at <= row.observed_at:
            continue
        keys.append(move.run_key)
        if is_bound_due(uncovered_moves(0, keys, 0, 0), bound):
            return move.moved_at
    return None


def delay(row: WouldLeakRow, log_planned: Sequence[ScheduleBlock], moves: Sequence[MainMove], bound: int) -> Delay:
    """The delay of *row*: up to the earlier of its rotation turn and the dispatch after the move that made it
    bound due. Counting the bound from zero at the red makes the second an upper bound."""
    assert row.observed_at is not None
    after = [block for block in log_planned if block.timestamp > row.observed_at and block.run_key != row.run_key]
    heat = row.heat_from_cursor
    turn = next(
        (n for n, block in enumerate(after) if heat is not None and block.cursor is not None and block.cursor >= heat),
        None,
    )
    moment = _bound_moment(row, moves, bound)
    due = None if moment is None else next((n for n, block in enumerate(after) if block.timestamp > moment), None)
    ends = [n for n in (turn, due) if n is not None]
    if not ends:
        return Delay(verifies=None, hours=None, verifies_so_far=len(after))
    end = min(ends)
    hours = (after[end].timestamp - row.observed_at).total_seconds() / 3600
    return Delay(verifies=end + 1, hours=hours, verifies_so_far=len(after))


def _per_100(count: int, landings: int) -> float | None:
    return None if landings == 0 else 100 * count / landings


def would_leaks(evidence: MarkEvidence, marks: PassMarks = PASS_MARKS) -> Section:
    """Section 2: would-leaks counted as catches per 100 landings, by directory, with their delays."""
    window = evidence.window.text()
    rule = (
        f'would-leak rows observed in {window}, counted as catches when joined_to is null (a joined row is the '
        'same red again); landings L are the distinct request ids of merge_finalized rows with state done; '
        'the mark is judged on all catches, settled or not'
    )
    title = '2. Would-leaks per 100 landings'
    log_planned = _log_planned(evidence)
    if not log_planned:
        return Section('would_leaks', title, rule, None, None)
    counted = catches(evidence)
    settled = counted.settled
    landed = len(evidence.landings)
    per_100 = _per_100(len(counted.rows), landed)
    directories: dict[str, dict[str, int]] = {}
    for row in counted.rows:
        entry = directories.setdefault(posixpath.dirname(row.file), {'all': 0, 'settled': 0})
        entry['all'] += 1
        entry['settled'] += int(row.settled)
    bound = evidence.schedule.bound_main_moves
    delays = [(row, delay(row, log_planned, evidence.moves, bound)) for row in counted.rows]
    reached = [entry.verifies for _row, entry in delays if entry.verifies is not None]
    met = per_100 is not None and per_100 <= marks.would_leaks_per_100_landings
    mark_text = marks.would_leaks_text()
    value = {
        'landings': landed,
        'catches': len(counted.rows),
        'catches_settled': len(settled),
        'joined': counted.joined,
        'untimed': counted.untimed,
        'per_100_landings': per_100,
        'settled_per_100_landings': _per_100(len(settled), landed),
        'by_directory': dict(sorted(directories.items())),
        'delays': [
            {'run_key': row.run_key, 'file': row.file, 'verifies': entry.verifies, 'hours': entry.hours}
            for row, entry in delays
        ],
        'delay_median_verifies': statistics.median(reached) if reached else None,
        'delay_max_verifies': max(reached) if reached else None,
        'pass_mark': mark_text,
        'met': met,
    }
    lines = [
        f'landings L: {landed}',
        f'catches: {len(counted.rows)} all, {len(settled)} settled; joined to an earlier red, not counted: '
        f'{counted.joined}; with no observed time, not placed: {counted.untimed}',
        f'per 100 landings: {_fmt(per_100)} all, {_fmt(value["settled_per_100_landings"])} settled',
        *(f'  {directory}: {entry["all"]} all, {entry["settled"]} settled' for directory, entry in value['by_directory'].items()),
        'delay: verifies and hours from the red to its rotation turn or to the dispatch after the move that made '
        'it bound due, whichever is earlier; the bound is counted from zero at the red, an upper bound',
        *(
            f'  {row.run_key} {row.file}: '
            + ('not reached' if entry.verifies is None else f'{entry.verifies} verifies, {entry.hours:.2f} hours')
            for row, entry in delays
        ),
        f'delay median {value["delay_median_verifies"]}, max {value["delay_max_verifies"]} verifies',
        f'pass mark: {mark_text}: {_met(met)}',
    ]
    figure = MarkFigure('would_leaks', f'{_fmt(per_100)} per 100 landings ({len(counted.rows)} catches)', met)
    return Section('would_leaks', title, rule, tuple(lines), value, (figure,))


def _move_times(moves: Sequence[MainMove]) -> dict[int, datetime]:
    return {move.seq: move.moved_at for move in moves}


def _schedule_leaks(leaks: Sequence[LeakRow]) -> tuple[LeakRow, ...]:
    return tuple(leak for leak in leaks if leak.leak_class == 'SCHEDULE')


def schedule_leaks(evidence: ReadoutEvidence) -> Section:
    """Section 2b: phase C's SCHEDULE leaks per 100 landings, placed in the window by their move."""
    marks = evidence.marks
    window = marks.window.text()
    rule = (
        f'leak rows of class SCHEDULE whose move (move_seq) is a main_move in {window}, per 100 landings; '
        'a leak whose move is not in the window is counted apart'
    )
    title = '2b. SCHEDULE leaks per 100 landings'
    if not evidence.leaks:
        return Section('schedule_leaks', title, rule, None, None)
    times = _move_times(marks.moves)
    leaks = _schedule_leaks(evidence.leaks)
    placed = [leak for leak in leaks if leak.move_seq in times]
    landed = len(marks.landings)
    value = {
        'landings': landed,
        'leaks': len(placed),
        'per_100_landings': _per_100(len(placed), landed),
        'not_in_window': len(leaks) - len(placed),
    }
    lines = (
        f'SCHEDULE leaks: {len(placed)} over {landed} landings, {_fmt(value["per_100_landings"])} per 100',
        f'SCHEDULE leaks whose move is not in the window: {value["not_in_window"]}',
    )
    return Section('schedule_leaks', title, rule, lines, value)


def helper_and_root_leaks(evidence: MarkEvidence) -> Section:
    """Section 3: catches on trees that changed a helper (by module) or a root input."""
    window = evidence.window.text()
    rule = (
        f'catches observed in {window} (section 2), each joined by run_key to its dispatch\'s block; '
        'a catch whose block is not among the window\'s rows is counted apart'
    )
    title = '3. Would-leaks on trees that changed a helper or a root input'
    if not _log_planned(evidence):
        return Section('helper_root_leaks', title, rule, None, None)
    blocks = {block.run_key: block for block in dispatches(evidence.blocks)}
    counted = catches(evidence).rows
    helper: Counter[str] = Counter()
    root = 0
    missing = 0
    for row in counted:
        block = blocks.get(row.run_key)
        if block is None:
            missing += 1
            continue
        helper.update(block.helper_changed)
        root += int(block.root_input_changed)
    value = {
        'catches': len(counted), 'helper_changed': dict(sorted(helper.items())), 'root_input_changed': root,
        'block_missing': missing,
    }
    lines = (
        f'catches: {len(counted)}; on a tree that changed a root input: {root}; block not found: {missing}',
        *(f'  helper changed in {module}: {count}' for module, count in value['helper_changed'].items()),
    )
    return Section('helper_root_leaks', title, rule, lines, value)


def net_value(evidence: MarkEvidence) -> Section:
    """Section 4: test-seconds saved less the configured price of each catch."""
    window = evidence.window.text()
    config = evidence.schedule
    f_price, g_price = config.leak_price_full_runs, config.delay_price_full_runs_per_request
    formula = 'sum over dispatches of (U - run seconds) - sum over catches of (F*U + g*U*d(d-1)/2)'
    rule = (
        f'planned log dispatches in {window} with a stored fit, and the catches of section 2; {formula}, '
        f'F={f_price:g} and g={g_price:g} from the config, U the catch\'s dispatch fit\'s full run, d its delay '
        'in verifies'
    )
    title = '4. Net value at the configured prices'
    log_planned = _log_planned(evidence)
    if not log_planned:
        return Section('net_value', title, rule, None, None)
    shares, _missing = dispatch_shares(log_planned, evidence.fits)
    saved = sum(share.full_run_seconds - share.run_seconds for share in shares)
    blocks = {block.run_key: block for block in dispatches(evidence.blocks)}
    cost = 0.0
    apart = 0
    lower = 0
    for row in catches(evidence).rows:
        block = blocks.get(row.run_key)
        fit = None if block is None or block.fit_id is None else evidence.fits.get(block.fit_id)
        if fit is None:
            apart += 1
            continue
        entry = delay(row, log_planned, evidence.moves, config.bound_main_moves)
        d = entry.verifies
        if d is None:
            lower += 1
            d = entry.verifies_so_far
        u = fit.full_run_seconds
        cost += f_price * u + g_price * u * d * (d - 1) / 2
    net = saved - cost
    mean_u = sum(share.full_run_seconds for share in shares) / len(shares) if shares else None
    value = {
        'saved_seconds': saved,
        'cost_seconds': cost,
        'net_seconds': net,
        'net_full_runs': None if mean_u is None else net / mean_u,
        'leak_price_full_runs': f_price,
        'delay_price_full_runs_per_request': g_price,
        'priced_apart': apart,
        'priced_at_a_lower_bound': lower,
    }
    lines = (
        f'net value = {formula}',
        f'  = {saved:.1f} - {cost:.1f} = {net:.1f} test-seconds, '
        + ('n/a full runs' if mean_u is None else f'{net / mean_u:.3f} full runs at the mean U {mean_u:.1f}'),
        f'catches whose dispatch or fit is not found, left out of the cost: {apart}',
        f'catches not yet reached, priced at their delay so far (a lower bound): {lower}',
    )
    return Section('net_value', title, rule, lines, value)


def stop_rule(evidence: ReadoutEvidence) -> Section:
    """The stop rule (§6.9): its trip state, and both measures over the trailing window of landings."""
    marks = evidence.marks
    n = marks.schedule.stop.window_landings
    rule = (
        f'mode_state as stored; the trailing window is the newest {n} landings in {marks.window.text()}; '
        'settled catches (section 2) and SCHEDULE leaks (section 2b) observed since the oldest of them'
    )
    title = 'Stop rule'
    state = evidence.mode_state
    trailing = marks.landings[-n:]
    since = trailing[0].landed_at if trailing else None
    settled = None if since is None else sum(
        1 for row in catches(marks).settled if row.observed_at is not None and row.observed_at >= since
    )
    times = _move_times(marks.moves)
    leaks = None if not evidence.leaks or since is None else sum(
        1 for leak in _schedule_leaks(evidence.leaks) if leak.move_seq in times and times[leak.move_seq] >= since
    )
    value = {
        'tripped': state.tripped,
        'tripped_at': None if state.tripped_at is None else state.tripped_at.isoformat(),
        'trip_reason': state.trip_reason,
        'rearmed_at': None if state.rearmed_at is None else state.rearmed_at.isoformat(),
        'window_landings': n,
        'trailing_landings': len(trailing),
        'trailing_since': None if since is None else since.isoformat(),
        'settled_catches': settled,
        'schedule_leaks': leaks,
    }
    if state.tripped_at is None:
        trip = 'not tripped'
    else:
        trip = f'tripped at {value["tripped_at"]}: {state.trip_reason}'
        if state.rearmed_at is not None:
            trip += f'; re-armed at {value["rearmed_at"]}'
    lines = (
        trip,
        f'trailing window: {len(trailing)} of {n} landings'
        + ('' if since is None else f', since {value["trailing_since"]}'),
        f'settled catches there: {"no landings in the window" if settled is None else settled}',
        f'SCHEDULE leaks there: {NO_PRODUCER if leaks is None else leaks}',
    )
    return Section('stop_rule', title, rule, lines, value)


def fit_hazards(evidence: ReadoutEvidence) -> Section:
    """Section 5: the newest fit's class hazards beside the configured start hazards, with the catches behind."""
    rule = 'the newest stored model fit; each priced class\'s fitted hazard beside the configured start hazard'
    title = '5. Fitted against start hazards'
    fit = evidence.newest_fit
    if fit is None:
        return Section('fit_hazards', title, rule, None, None)
    start = evidence.marks.schedule.start_hazards()
    classes = {
        cls.value: {'fitted': fit.hazard.get(cls), 'start': start.for_class(cls), 'catches': fit.catches.get(cls, 0)}
        for cls in PRICED_CLASSES
    }
    rates = fit.flake_rate
    flake = None if rates is None else {
        'files': len(rates), 'mean': statistics.fmean(rates.values()) if rates else None,
    }
    value = {
        'fit_id': fit.fit_id,
        'fitted_at': fit.fitted_at.isoformat(),
        'timed_files': len(fit.seconds),
        'full_run_seconds': fit.full_run_seconds,
        'flake_rate': flake,
        'classes': classes,
    }
    flake_text = 'absent' if flake is None else f'{flake["files"]} files with a rate, mean {_fmt(flake["mean"])}'
    lines = (
        f'fit {fit.fit_id}, fitted at {value["fitted_at"]}; timed files: {len(fit.seconds)}; '
        f'U {fit.full_run_seconds:.1f} test-seconds',
        f'flake rate: {flake_text}',
        *(
            f'  {cls}: fitted {_hazard(entry["fitted"])} against start {_hazard(entry["start"])}, '
            f'{entry["catches"]} catches'
            for cls, entry in classes.items()
        ),
    )
    return Section('fit_hazards', title, rule, lines, value)


def _hazard(value: float | None) -> str:
    return 'n/a' if value is None else f'{value:.3g}'


def predicted_against_measured(evidence: ReadoutEvidence) -> Section:
    """Section 7: the fit's seconds for the files each local merge run executed, against what the run took."""
    marks = evidence.marks
    rule = (
        f'local merge-stage runs of the outcome store recorded in {marks.window.text()}, each matched by its sha '
        'to a planned dispatch\'s merge_sha; predicted sums that dispatch\'s fit seconds over the files the run '
        'executed (an untimed file counts 0, as the planner does), measured sums the run\'s own seconds'
    )
    title = '7. Predicted against measured seconds'
    runs = evidence.outcome_runs
    if not runs:
        return Section('predicted_vs_measured', title, rule, None, None)
    by_sha: dict[str, ModelFit] = {}
    for block in _planned(marks):
        fit = None if block.fit_id is None else marks.fits.get(block.fit_id)
        if block.merge_sha is not None and fit is not None:
            by_sha.setdefault(block.merge_sha, fit)
    predicted = measured = 0.0
    compared = 0
    for run in runs:
        fit = None if run.sha is None else by_sha.get(run.sha)
        if fit is None:
            continue
        compared += 1
        predicted += sum(fit.seconds.get(file, 0.0) for file in run.files)
        measured += sum(run.files.values())
    value = {
        'runs_compared': compared,
        'predicted_seconds': predicted,
        'measured_seconds': measured,
        'ratio': _share(measured, predicted),
        'no_block': len(runs) - compared,
    }
    lines = (
        f'runs compared: {compared}; with no planned block or stored fit, counted apart: {value["no_block"]}',
        f'predicted {predicted:.1f}, measured {measured:.1f} test-seconds; measured/predicted {_fmt(value["ratio"])}',
    )
    return Section('predicted_vs_measured', title, rule, lines, value)


def bound_breaches(evidence: MarkEvidence, marks: PassMarks = PASS_MARKS) -> Section:
    """Section 10: the bound-breach events of the window, each entry judged by the planner's own predicate."""
    rule = (
        f'merge_schedule_bound_breach events in {evidence.window.text()}, the record made at the move; each entry '
        'judged by plan.is_bound_due, an entry it does not call due shown as inconsistent; lane moves are the '
        'window\'s main_move rows with a run key and a selection'
    )
    title = '10. Bound breaches'
    lane_moves = sum(1 for move in evidence.moves if move.run_key is not None and move.excluded_bits is not None)
    events = evidence.breaches
    if not lane_moves and not events:
        return Section('bound_breaches', title, rule, None, None)
    entries = [
        {
            'run_key': event.run_key, 'tip_commit': event.tip_commit, 'path': entry.path,
            'uncovered': entry.uncovered, 'bound': entry.bound,
            'inconsistent': not is_bound_due(entry.uncovered, entry.bound),
        }
        for event in events for entry in event.entries
    ]
    met = len(entries) <= marks.bound_breaches
    mark_text = marks.bound_text()
    value = {
        'lane_moves': lane_moves,
        'breach_moves': len(events),
        'breach_files': len(entries),
        'inconsistent': sum(1 for entry in entries if entry['inconsistent']),
        'entries': entries,
        'pass_mark': mark_text,
        'met': met,
    }
    lines = (
        f'lane moves with a selection: {lane_moves}; moves with a breach: {len(events)}; files: {len(entries)}',
        *(
            f'  {entry["run_key"]} {entry["path"]}: '
            + ('no usable coverage' if entry['uncovered'] is None else f'{entry["uncovered"]} moves uncovered')
            + f', bound {entry["bound"]}' + (' (inconsistent: the predicate does not call it due)' if entry['inconsistent'] else '')
            for entry in entries
        ),
        f'pass mark: {mark_text}: {_met(met)}',
    )
    return Section('bound_breaches', title, rule, lines, value, (MarkFigure('bound', f'{len(entries)} breach entries', met),))


@dataclass(frozen=True)
class ReplayJudgement:
    """The window's replays: which can be judged against their plain-pass baseline, and the aggregate mark."""

    replays: tuple[ReplayRecord, ...]
    judged: tuple[tuple[ReplayRecord, DispatchShare], ...]
    unjudged: int

    @property
    def with_baseline(self) -> tuple[ReplayRecord, ...]:
        return tuple(record for record in self.replays if record.baseline is not None)

    def allowed_wall(self, marks: PassMarks) -> float:
        """Σ (1 − factor × share left out) × plain-pass wall over the judged replays."""
        return sum(
            (1 - marks.replay_saving_factor * share.left_out_share) * record.baseline.wall_seconds
            for record, share in self.judged
            if record.baseline is not None
        )

    @property
    def replay_wall(self) -> float:
        return sum(record.wall_seconds for record, _share in self.judged)


def judge_replays(evidence: MarkEvidence) -> ReplayJudgement:
    """A replay with a baseline is judged when every module completed and its move's block and fit are found."""
    blocks = {block.run_key: block for block in _planned(evidence)}
    judged = []
    unjudged = 0
    for record in evidence.replays:
        if record.baseline is None:
            continue
        block = blocks.get(record.run_key)
        shares, _missing = dispatch_shares(() if block is None else (block,), evidence.fits)
        if not shares or not all(module.completed for module in record.modules):
            unjudged += 1
            continue
        judged.append((record, shares[0]))
    return ReplayJudgement(replays=evidence.replays, judged=tuple(judged), unjudged=unjudged)


def subset_replays(evidence: MarkEvidence, marks: PassMarks = PASS_MARKS) -> Section:
    """Section 11: the subset replays' wall time beside their plain-pass baseline's, judged in aggregate."""
    mark_text = marks.replay_time_text()
    rule = (
        f'replay records started in {evidence.window.text()}; a replay with a baseline is judged when every '
        'module completed and its move\'s planned block and fit are found, its share left out from that block '
        f'(section 1\'s arithmetic); pass mark: {mark_text}'
    )
    title = '11. Subset replays'
    if not evidence.replays:
        return Section('subset_replays', title, rule, None, None)
    judgement = judge_replays(evidence)
    with_baseline = judgement.with_baseline
    judged = bool(judgement.judged)
    wall = judgement.replay_wall if judged else None
    allowed = judgement.allowed_wall(marks) if judged else None
    met = wall is not None and allowed is not None and wall <= allowed
    value = {
        'replays': len(judgement.replays),
        'with_baseline': len(with_baseline),
        'without_baseline': len(judgement.replays) - len(with_baseline),
        'judged': len(judgement.judged),
        'unjudged': judgement.unjudged,
        'max_apart_seconds': max(
            (record.baseline.apart_seconds for record in with_baseline if record.baseline is not None), default=None,
        ),
        'replay_wall_seconds': wall,
        'allowed_wall_seconds': allowed,
        'pass_mark': mark_text,
        'met': met,
    }
    failures = subset_failures(evidence, marks)
    value.update({
        'failing_ids': failures.failing_ids,
        'unowned': list(failures.unowned),
        'failing_overflow': failures.overflow,
        'subset_failures_pass_mark': marks.subset_failures_text(),
        'subset_failures_met': failures.met,
    })
    measured = None if wall is None or allowed is None else f'{wall:.1f} replay wall against {allowed:.1f} allowed'
    apart = value['max_apart_seconds']
    lines = (
        f'replays: {value["replays"]}; with a plain-pass baseline: {value["with_baseline"]}; without: '
        f'{value["without_baseline"]}; with a baseline but not judged: {judgement.unjudged}',
        f'largest apart_seconds: {"n/a" if apart is None else f"{apart:.0f}"}',
        f'replay time over {len(judgement.judged)} judged replays: {measured or NO_PRODUCER}: {_met(met)}',
        f'failing ids: {failures.failing_ids}; unowned: {len(failures.unowned)}; hidden by the cap: '
        f'{failures.overflow}; pass mark: {marks.subset_failures_text()}: {_met(failures.met)}',
        *(f'  unowned: {test_id}' for test_id in failures.unowned),
    )
    figures = (
        MarkFigure('replay_time', measured, met),
        MarkFigure(
            'subset_failures',
            f'{len(failures.unowned)} unowned of {failures.failing_ids}, {failures.overflow} hidden', failures.met,
        ),
    )
    return Section('subset_replays', title, rule, lines, value, figures)


@dataclass(frozen=True)
class SubsetFailures:
    failing_ids: int
    unowned: tuple[str, ...]
    overflow: int
    met: bool


def _debt_owner(test_id: str, evidence: MarkEvidence) -> str | None:
    """The smallest owner among the open debts that own *test_id*: a debt whose id equals it, or one that names
    exactly one node in the checkout, the very node *test_id* alone names there."""
    checkout = evidence.checkout_nodeids
    names = checkout.get(test_id, frozenset())
    owners = (
        owner for debt, owner in evidence.open_owners.items()
        if debt == test_id or (len(names) == 1 and checkout.get(debt) == names)
    )
    return min(owners, default=None)


def subset_failures(evidence: MarkEvidence, marks: PassMarks = PASS_MARKS) -> SubsetFailures:
    """Who owns the window's subset-only failures: a merge-schedule-replay episode's covering task, or an open
    flake debt's owner, whichever id shape the debt was recorded under.

    The debt match fails closed. Short of an id equal to the failing id, the debt and the failure must each
    name exactly one node in the checkout (readout_sources.py::read_checkout_nodeids), and the same one. So a
    module-relative debt whose path names test files of two modules owns nothing, and neither does any debt of
    a failing id that names two files. An id the record's cap hid cannot be shown to have an owner, so any
    overflow fails."""
    failing = sorted({test_id for record in evidence.replays for test_id in record.failing})
    unowned = tuple(
        test_id for test_id in failing
        if test_id not in evidence.replay_owners and _debt_owner(test_id, evidence) is None
    )
    overflow = sum(record.failing_overflow for record in evidence.replays)
    met = len(unowned) <= marks.unowned_subset_failures and overflow == 0
    return SubsetFailures(failing_ids=len(failing), unowned=unowned, overflow=overflow, met=met)


def controls(evidence: ReadoutEvidence) -> Section:
    """Section 12: the control runs, their median seconds and the share that ended over budget."""
    rule = (
        f'control_run rows in {evidence.marks.window.text()} with seconds and over_budget (PRD 6.6); a row '
        'lacking either is counted unreadable'
    )
    title = '12. Controls'
    found = evidence.controls
    if not found.runs and not found.unreadable:
        return Section('controls', title, rule, None, None)
    runs = found.runs
    value = {
        'runs': len(runs),
        'median_seconds': statistics.median(run.seconds for run in runs) if runs else None,
        'over_budget_share': _share(sum(1 for run in runs if run.over_budget), len(runs)),
        'unreadable': found.unreadable,
    }
    median = value['median_seconds']
    lines = (
        f'controls run: {len(runs)}; unreadable rows: {found.unreadable}',
        f'median seconds: {"n/a" if median is None else f"{median:.1f}"}; share over budget: '
        f'{_fmt(value["over_budget_share"])}',
    )
    return Section('controls', title, rule, lines, value)


def causing_landings(evidence: ReadoutEvidence) -> Section:
    """Section 13: the landed requests later named as a causing landing, by leak class."""
    marks = evidence.marks
    rule = (
        f'leak rows whose move (move_seq) is a main_move in {marks.window.text()}; a leak with a cause_task_id '
        'names its causing landing; a leak whose move is not in the window is counted apart'
    )
    title = '13. Landed requests later named as a causing landing'
    if not evidence.leaks:
        return Section('causing_landings', title, rule, None, None)
    times = _move_times(marks.moves)
    placed = [leak for leak in evidence.leaks if leak.move_seq in times]
    by_class: dict[str, dict[str, Any]] = {}
    for leak in placed:
        if leak.cause_task_id is None:
            continue
        entry = by_class.setdefault(leak.leak_class or 'unknown', {'leaks': 0, 'causing_tasks': set()})
        entry['leaks'] += 1
        entry['causing_tasks'].add(leak.cause_task_id)
    classes = {
        cls: {'leaks': entry['leaks'], 'causing_tasks': sorted(entry['causing_tasks'])}
        for cls, entry in sorted(by_class.items())
    }
    value = {
        'leaks': len(placed),
        'with_cause': sum(entry['leaks'] for entry in classes.values()),
        'by_class': classes,
        'not_in_window': len(evidence.leaks) - len(placed),
    }
    lines = (
        f'leaks: {len(placed)}; naming a causing landing: {value["with_cause"]}; move not in the window: '
        f'{value["not_in_window"]}',
        *(
            f'  {cls}: {entry["leaks"]} leaks, causing tasks {", ".join(entry["causing_tasks"])}'
            for cls, entry in classes.items()
        ),
    )
    return Section('causing_landings', title, rule, lines, value)


def _entry_value(entry: NegativeValueEntry) -> dict[str, Any]:
    return {
        'path': entry.path, 'cls': entry.cls.value, 'seconds': entry.seconds, 'catch_value': entry.catch_value,
        'excess': entry.excess, 'flake_cost': entry.flake_cost, 'owner': entry.owner,
    }


def _entry_line(entry: NegativeValueEntry, figure: str) -> str:
    owner = 'no owner' if entry.owner is None else f'owner task {entry.owner}'
    return f'  {entry.path} ({entry.cls.value}): {figure}, catch value {entry.catch_value:.2f}; {owner}'


def negative_value(evidence: ReadoutEvidence) -> Section:
    """Section 14: D14's two lists at main's head, from the newest fit."""
    rule = (
        'main\'s head planned as one new request (m = e = 1) with the newest fit; catch value is model.value at '
        f'zero seconds; list 1: run seconds above the catch value, by the excess, ties by path, at most {LIST_CAP}; '
        'list 2: flake rate x K x U above the catch value; owners are open de-flake tasks'
    )
    title = '14. D14: files worth less than they cost'
    lists = evidence.negative_value
    if lists is None:
        return Section('negative_value', title, rule, None, None)
    if isinstance(lists, ScheduleUnavailable):
        value: dict[str, Any] = {'unavailable': {'reason': lists.reason.value, 'detail': lists.detail}}
        return Section('negative_value', title, rule, (f'plan unavailable: {lists.reason.value} ({lists.detail})',), value)
    first, second = lists.run_longer_than_value, lists.flake_costlier_than_value
    value = {
        'head': lists.head,
        'run_longer_than_value': [_entry_value(entry) for entry in first],
        'run_longer_total': lists.run_longer_total,
        'flake_costlier_than_value': [_entry_value(entry) for entry in second],
    }
    lines = (
        f'main head {lists.head}',
        f'list 1, run time above catch value: {lists.run_longer_total} files, {len(first)} shown',
        *(_entry_line(entry, f'{entry.seconds:.1f} s, excess {entry.excess or 0.0:.2f}') for entry in first),
        f'list 2, flake cost above catch value: {len(second)} files',
        *(_entry_line(entry, f'flake cost {entry.flake_cost or 0.0:.2f}') for entry in second),
    )
    return Section('negative_value', title, rule, lines, value)


class MarkOutcome(StrEnum):
    """A turn-on mark's verdict; no producer is not met."""

    MET = 'met'
    NOT_MET = 'not_met'
    NO_PRODUCER = 'no_producer'


@dataclass(frozen=True)
class MarkVerdict:
    """One turn-on mark: what was measured, against what, and its outcome.

    *minimum* and *reason* are set on the landings mark alone: the landing count it needs, and why.
    """

    key: str
    measured: str | None
    threshold: str
    verdict: MarkOutcome
    minimum: int | None = None
    reason: str | None = None

    @property
    def met(self) -> bool:
        return self.verdict is MarkOutcome.MET


#: Why the turn-on needs as many landings as the stop rule's window (§6.9, L5).
LANDING_MINIMUM_REASON = (
    'the stop rule (§6.9, L5) judges the leak rate over stop.window_landings landings, so a turn-on on fewer '
    'would pass evidence the stop rule could not judge; fourteen days at 190 to 290 landings a week is about '
    '380 to 580'
)


def _outcome(met: bool) -> MarkOutcome:
    return MarkOutcome.MET if met else MarkOutcome.NOT_MET


def _from_section(key: str, section: Section, threshold: str) -> MarkVerdict:
    """The mark *key* read off its section's figure: no producer when the section or its figure measured nothing."""
    figure = next((figure for figure in section.figures if figure.key == key), None)
    if figure is None or figure.measured is None:
        return MarkVerdict(key, None, threshold, MarkOutcome.NO_PRODUCER)
    return MarkVerdict(key, figure.measured, threshold, _outcome(figure.met))


def mark_verdicts(evidence: MarkEvidence, marks: PassMarks = PASS_MARKS) -> tuple[MarkVerdict, ...]:
    """The turn-on marks, each judged from the figure of the function that prints its section."""
    replays = subset_replays(evidence, marks)
    minimum = evidence.schedule.stop.window_landings
    landed = len(evidence.landings)
    return (
        _from_section('would_leaks', would_leaks(evidence, marks), marks.would_leaks_text()),
        _from_section('bound', bound_breaches(evidence, marks), marks.bound_text()),
        _from_section('unavailable', unavailable_plans(evidence, marks), marks.unavailable_text()),
        _from_section('replay_time', replays, marks.replay_time_text()),
        _from_section('subset_failures', replays, marks.subset_failures_text()),
        MarkVerdict(
            'landings', str(landed), f'at least {minimum} landings', _outcome(landed >= minimum),
            minimum=minimum, reason=LANDING_MINIMUM_REASON,
        ),
    )


def readout_sections(evidence: ReadoutEvidence) -> tuple[Section, ...]:
    """Every section, in the readout's order."""
    marks = evidence.marks
    return (
        share_of_test_seconds(marks),
        would_leaks(marks),
        schedule_leaks(evidence),
        helper_and_root_leaks(marks),
        net_value(marks),
        fit_hazards(evidence),
        price_of_the_bound(marks),
        predicted_against_measured(evidence),
        unavailable_plans(marks),
        remote_digests(marks),
        bound_breaches(marks),
        subset_replays(marks),
        controls(evidence),
        causing_landings(evidence),
        negative_value(evidence),
        stop_rule(evidence),
    )
