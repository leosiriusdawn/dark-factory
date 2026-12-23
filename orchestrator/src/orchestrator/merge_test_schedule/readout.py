"""The schedule readout's sections and turn-on marks (task 12430; plans/rotating-merge-test-schedule-prd.md §6.5).

Each section is a pure function of the evidence readout_sources.py read, returning one Section: its lines for
the text readout and its value for --json, both None when no producer has written what it measures. A mark
is judged from the value of the function that prints its section, so a mark and its section cannot disagree.
"""
from __future__ import annotations

import posixpath
import statistics
from collections import Counter
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime
from typing import Any

from orchestrator.merge_test_schedule.model import Mode, ModelFit
from orchestrator.merge_test_schedule.plan import is_bound_due, uncovered_moves
from orchestrator.merge_test_schedule.readout_sources import (
    MarkEvidence,
    ReadoutEvidence,
    ReadoutReadError,
    ReadWindow,
    ScheduleBlock,
    read_mark_evidence,
    read_readout_evidence,
)
from orchestrator.merge_test_schedule.state import LeakRow, MainMove, WouldLeakRow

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
    mark_text = f'at most {marks.would_leaks_per_100_landings:g} per 100 landings'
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
    return Section('would_leaks', title, rule, tuple(lines), value)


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


def readout_sections(evidence: ReadoutEvidence) -> tuple[Section, ...]:
    """Every section, in the readout's order."""
    marks = evidence.marks
    return (
        share_of_test_seconds(marks),
        would_leaks(marks),
        schedule_leaks(evidence),
        helper_and_root_leaks(marks),
        net_value(marks),
        price_of_the_bound(marks),
        unavailable_plans(marks),
        remote_digests(marks),
        stop_rule(evidence),
    )
