#!/usr/bin/env python3
"""Read-only readout of the merge lane's batch evidence (plans/merge-pool-batches-prd.md task ε, sections 8 and 9).

Reads a window of an orchestrator runs.db: the merge_observation,
merge_batch_state, merge_scan and merge_verify_cancelled rows, each through
the decoder its writer owns, and the queue rows scripts/merge_lane_throughput.py
reads. It prints the figures PRD section 9 names. A section with no rows of
its kind prints ``no <kind> rows yet``, which is not a zero count.

Usage:
    merge_evidence_readout.py [--window SPEC] [--project-root ROOT] [--db PATH]

SPEC is the shared grammar scripts/_report_stats.py::WINDOW_GRAMMAR.

STRICTLY READ-ONLY: the db is opened through a ``mode=ro`` URI, so a write
fails and a wrong path raises instead of creating a db.
"""
from __future__ import annotations

import argparse
import bisect
import sqlite3
import sys
from collections import Counter, defaultdict
from collections.abc import Callable, Iterable, Mapping, Sequence
from contextlib import closing
from dataclasses import dataclass
from datetime import UTC, date, datetime, time, timedelta
from functools import cached_property
from pathlib import Path
from typing import Any, Generic, TypeVar

import _checkout as _checkout
import merge_lane_throughput as mlt
from _report_stats import WINDOW_GRAMMAR, parse_instant, parse_window
from merge_lane_throughput import _series
from orchestrator.event_store import EventType
from orchestrator.merge_lane.batch_state import ChangeRow, RowChange, read_change_row
from orchestrator.merge_lane.culprit_scan import CheckStatus, MemberVerdict, ScanOutcome
from orchestrator.merge_lane.observation import MergeObservationRecord, read_merge_observation
from orchestrator.merge_lane.scan_lane import MergeScanRecord, read_merge_scan
from orchestrator.merge_lane.tested_tree import TreeMember
from orchestrator.merge_lane.verify_cancellation import (
    VerifyCancelCause,
    VerifyCancelRecord,
    read_merge_verify_cancelled,
)
from shared.merge_evidence import Check, Evidence, NoEvidence
from shared.project_layout import runs_db

EXIT_FAULT = 2
SECTION_PREFIX = '-- '
INDENT = '  '

RecordT = TypeVar('RecordT')
Event = dict[str, Any]


@dataclass(frozen=True)
class Stamped(Generic[RecordT]):
    """A decoded row with its events-table timestamp."""

    at: datetime
    record: RecordT


@dataclass(frozen=True)
class EvidenceRows:
    """Every row the readout reads, decoded; ``skipped`` counts the undecodable rows per event type."""

    window: tuple[datetime, datetime]
    observations: tuple[Stamped[MergeObservationRecord], ...] = ()
    changes: tuple[Stamped[ChangeRow], ...] = ()
    scans: tuple[Stamped[MergeScanRecord], ...] = ()
    cancels: tuple[Stamped[VerifyCancelRecord], ...] = ()
    heartbeats: tuple[Event, ...] = ()
    queued: tuple[Event, ...] = ()
    dequeued: tuple[Event, ...] = ()
    verifies: tuple[Event, ...] = ()
    finalized: tuple[Event, ...] = ()
    skipped: Mapping[str, int] | None = None

    def changes_of(self, *changes: RowChange) -> list[Stamped[ChangeRow]]:
        return [row for row in self.changes if row.record.change in changes]

    def observation_of(self, observation_id: str) -> MergeObservationRecord | None:
        """The newest merge_observation row of *observation_id*."""
        return self._observations_by_id.get(observation_id)

    def scan_of(self, observation_id: str) -> MergeScanRecord | None:
        """The newest merge_scan row of *observation_id*."""
        return self._scans_by_id.get(observation_id)

    def alone_reason_of(self, red_set: str) -> str | None:
        """The fallback the first 'alone' row of the red batch *red_set* names."""
        return self._alone_reasons.get(red_set)

    @cached_property
    def _observations_by_id(self) -> Mapping[str, MergeObservationRecord]:
        return {row.record.observation_id: row.record for row in self.observations}

    @cached_property
    def _scans_by_id(self) -> Mapping[str, MergeScanRecord]:
        return {row.record.observation_id: row.record for row in self.scans}

    @cached_property
    def _alone_reasons(self) -> Mapping[str, str]:
        reasons: dict[str, str] = {}
        for row in self.changes_of(RowChange.ALONE):
            if row.record.red_set is not None and row.record.alone_reason is not None:
                reasons.setdefault(row.record.red_set, row.record.alone_reason)
        return reasons


# ---------------------------------------------------------------------------
# The decode layer: each row through its writer's decoder.
# ---------------------------------------------------------------------------


def _decoded(
    events: Sequence[Event], decode: Callable[[object], RecordT]
) -> tuple[tuple[Stamped[RecordT], ...], int]:
    """The rows of *events* that *decode* reads and that carry a timestamp, and how many it skipped."""
    rows: list[Stamped[RecordT]] = []
    for event in events:
        at = parse_instant(event.get('timestamp'))
        try:
            record = decode(event.get('data'))
        except ValueError:
            continue
        if at is not None:
            rows.append(Stamped(at, record))
    return tuple(rows), len(events) - len(rows)


def load_rows(conn: sqlite3.Connection, window: tuple[datetime, datetime]) -> EvidenceRows:
    lo, hi = window

    def load(event_type: EventType) -> list[Event]:
        return mlt.load_events(conn, event_type.value, lo, hi)

    observations, skipped_observations = _decoded(load(EventType.merge_observation), read_merge_observation)
    changes, skipped_changes = _decoded(load(EventType.merge_batch_state), read_change_row)
    scans, skipped_scans = _decoded(load(EventType.merge_scan), read_merge_scan)
    cancels, skipped_cancels = _decoded(load(EventType.merge_verify_cancelled), read_merge_verify_cancelled)
    return EvidenceRows(
        window=window,
        observations=observations, changes=changes, scans=scans, cancels=cancels,
        heartbeats=tuple(load(EventType.merge_heartbeat)),
        queued=tuple(load(EventType.merge_queued)),
        dequeued=tuple(load(EventType.merge_dequeued)),
        verifies=tuple(load(EventType.merge_verify)),
        finalized=tuple(load(EventType.merge_finalized)),
        skipped={
            EventType.merge_observation.value: skipped_observations,
            EventType.merge_batch_state.value: skipped_changes,
            EventType.merge_scan.value: skipped_scans,
            EventType.merge_verify_cancelled.value: skipped_cancels,
        },
    )


# ---------------------------------------------------------------------------
# The sections: each EvidenceRows -> its lines.
# ---------------------------------------------------------------------------


def no_rows(kind: str) -> list[str]:
    return [f'{INDENT}no {kind} rows yet']


def figures(series: Mapping[str, Any], unit: str) -> str:
    """A merge_lane_throughput series as one line of n, p50, p90 and max."""
    if not series['n']:
        return 'n 0'
    return (
        f"n {series['n']}  p50 {series['p50']:.1f}{unit}  p90 {series['p90']:.1f}{unit}  "
        f"max {series['max']:.1f}{unit}"
    )


def series_line(values: Sequence[float], unit: str) -> str:
    return INDENT + figures(_series(values), unit)


def tally(counts: Counter[str]) -> list[str]:
    """One indented line per label, the most frequent first."""
    return [f'{INDENT * 2}{label}: {count}' for label, count in sorted(counts.items(), key=lambda kv: (-kv[1], kv[0]))]


def per_day(events: Iterable[Event]) -> list[tuple[date, list[Event]]]:
    """*events* grouped by the UTC day of their timestamp, oldest day first; an unstamped row is left out."""
    days: dict[date, list[Event]] = defaultdict(list)
    for event in events:
        at = parse_instant(event.get('timestamp'))
        if at is not None:
            days[at.date()].append(event)
    return sorted(days.items())


def check_label(check: Check) -> str:
    return check.test_id or f'{check.kind.value} {check.module}'


def scan_route(scan: MergeScanRecord) -> str:
    """How a scan ended: its verdict's outcome, or the reason it was abandoned."""
    return scan.verdict.outcome.value if scan.verdict is not None else f'abandoned ({scan.reason})'


def own_member_count(observation: MergeObservationRecord) -> int | None:
    return None if observation.tree is None else len(observation.tree.own_members)


def red_batches_of(rows: EvidenceRows) -> list[Stamped[MergeObservationRecord]]:
    """The red observations of a batch: two or more own members."""
    return [
        row for row in rows.observations
        if row.record.facts.evidence is Evidence.RED and (own_member_count(row.record) or 0) >= 2
    ]


@dataclass(frozen=True)
class MemberAt:
    """A request a scan judged, or a change row named, with its tip and task as the batch's tree records them."""

    request_id: str
    task_id: str | None
    tip: str | None
    at: datetime


def tree_member(rows: EvidenceRows, observation_id: str, request_id: str) -> TreeMember | None:
    """The member *request_id* of the tree observation *observation_id* verified."""
    observation = rows.observation_of(observation_id)
    if observation is None or observation.tree is None:
        return None
    return next((member for member in observation.tree.members if member.request_id == request_id), None)


def judged(rows: EvidenceRows, verdict: MemberVerdict) -> list[MemberAt]:
    """Each request a scan judged *verdict*, with its tip in the scanned tree, oldest scan first."""
    found = []
    for row in rows.scans:
        members = {} if row.record.verdict is None else row.record.verdict.members
        for request_id, judgement in members.items():
            if judgement is verdict:
                member = tree_member(rows, row.record.observation_id, request_id)
                task_id, tip = (None, None) if member is None else (member.task_id, member.tip)
                found.append(MemberAt(request_id, task_id, tip, row.at))
    return found


def cleared_facts(rows: EvidenceRows) -> dict[tuple[str, str | None], datetime]:
    """Each distinct (request id, tip) a scan's verdict or a 'cleared' change row cleared, at its first clearing."""
    facts = [(fact.request_id, fact.tip, fact.at) for fact in judged(rows, MemberVerdict.CLEARED)]
    facts += [
        (request_id, row.record.tip, row.at)
        for row in rows.changes_of(RowChange.CLEARED) for request_id in row.record.request_ids
    ]
    first: dict[tuple[str, str | None], datetime] = {}
    for request_id, tip, at in facts:
        first[(request_id, tip)] = min(at, first.get((request_id, tip), at))
    return first


def landings_by_day(rows: EvidenceRows) -> dict[date, int]:
    """merge_lane_throughput's landings in the window, on every UTC day it touches."""
    lo, hi = rows.window
    first_midnight = datetime.combine(lo.astimezone(UTC).date(), time(), UTC)
    per_day = mlt.compute_landings_per_day(rows.finalized, first_midnight, hi)['per_day']
    return {date.fromisoformat(day): count for day, count in per_day.items()}


def verifies_per_landing(rows: EvidenceRows) -> list[str]:
    """Verdicts that were not skipped over landings, per UTC day; a day with landings and no verdict row says so."""
    if not rows.observations:
        return no_rows('merge_observation')
    observed = {row.at.date() for row in rows.observations}
    verifies = Counter(
        row.at.date() for row in rows.observations if row.record.facts.no_evidence is not NoEvidence.SKIPPED
    )
    landings = landings_by_day(rows)
    lines = []
    for day in sorted(observed | {day for day, count in landings.items() if count}):
        if day not in observed:
            lines.append(f'{INDENT}{day.isoformat()}  no merge_observation rows  landings {landings[day]}')
            continue
        ratio = f'{verifies[day] / landings[day]:.2f}' if landings[day] else '-'
        lines.append(
            f'{INDENT}{day.isoformat()}  verifies {verifies[day]}  landings {landings[day]}  per landing {ratio}'
        )
    return lines


def batch_sizes(rows: EvidenceRows) -> list[str]:
    """Verified batches by their own-member count."""
    if not rows.observations:
        return no_rows('merge_observation')
    counts = [own_member_count(row.record) for row in rows.observations]
    sizes = Counter(count for count in counts if count is not None)
    lines = [f'{INDENT}{size} own members: {n}' for size, n in sorted(sizes.items())]
    not_recorded = counts.count(None)
    return lines + ([f'{INDENT}tree not recorded: {not_recorded}'] if not_recorded else [])


def red_route(rows: EvidenceRows, observation_id: str) -> str:
    """Where a red batch went: its scan's end, else the fallback an alone row names, else nowhere recorded."""
    scan = rows.scan_of(observation_id)
    if scan is not None:
        return scan_route(scan)
    reason = rows.alone_reason_of(observation_id)
    return 'no route recorded' if reason is None else f'fallback: {reason}'


def red_blocker(observation: MergeObservationRecord) -> str:
    failing = observation.facts.failing
    return 'none (scannable)' if failing is None or failing.blocker is None else failing.blocker.value


def red_batches(rows: EvidenceRows) -> list[str]:
    reds = [row.record for row in red_batches_of(rows)]
    if not reds:
        return no_rows('red merge_observation')
    return [
        f'{INDENT}by scan outcome:', *tally(Counter(red_route(rows, red.observation_id) for red in reds)),
        f'{INDENT}by blocker:', *tally(Counter(red_blocker(red) for red in reds)),
    ]


def seconds_per_scanned_tree(rows: EvidenceRows) -> list[str]:
    if not rows.scans:
        return no_rows('merge_scan')
    return [series_line([secs for row in rows.scans for secs in row.record.tree_secs], 's')]


def scan_queue_waits(rows: EvidenceRows) -> list[str]:
    if not rows.scans:
        return no_rows('merge_scan')
    return [series_line([row.record.waited_secs for row in rows.scans if row.record.waited_secs is not None], 's')]


def time_in_scan(rows: EvidenceRows) -> list[str]:
    """From each scan_begun row to the first end row of its scan; a scan with none is open."""
    begun = rows.changes_of(RowChange.SCAN_BEGUN)
    if not begun:
        return no_rows('scan_begun')
    ends: dict[str | None, list[datetime]] = defaultdict(list)
    for row in rows.changes_of(RowChange.SCAN_APPLIED, RowChange.SCAN_ABANDONED):
        ends[row.record.observation_id].append(row.at)
    durations: list[float] = []
    for start in begun:
        end = next((at for at in ends[start.record.observation_id] if at >= start.at), None)
        if end is not None:
            durations.append((end - start.at).total_seconds())
    return [series_line(durations, 's'), f'{INDENT}open: {len(begun) - len(durations)}']


def settled_something(scan: MergeScanRecord) -> bool:
    return scan.verdict is not None and any(
        verdict in (MemberVerdict.CULPRIT, MemberVerdict.CLEARED) for verdict in scan.verdict.members.values()
    )


def verify_host(rows: EvidenceRows, observation_id: str) -> str:
    observation = rows.observation_of(observation_id)
    return 'observation not read' if observation is None else observation.facts.host


def scans_that_settled_nothing(rows: EvidenceRows) -> list[str]:
    """Scans that neither convicted nor cleared a member, by how they ended; those that reproduced nothing by verify host."""
    if not rows.scans:
        return no_rows('merge_scan')
    unsettled = [row.record for row in rows.scans if not settled_something(row.record)]
    lines = [f'{INDENT}{len(unsettled)} of {len(rows.scans)} scans']
    if unsettled:
        lines += [f'{INDENT}by outcome:', *tally(Counter(scan_route(scan) for scan in unsettled))]
    hosts = Counter(
        verify_host(rows, scan.observation_id) for scan in unsettled
        if scan.verdict is not None and scan.verdict.outcome is ScanOutcome.NOT_REPRODUCED
    )
    if hosts:
        lines += [f'{INDENT}not reproduced, by verify host:', *tally(hosts)]
    return lines


def absent_on_root_present_on_base(scan: MergeScanRecord) -> list[Check]:
    """The checks absent on the scan's root tree and present on its base tree."""
    statuses = {tree.tree: tree.statuses for tree in scan.trees}
    root, base = statuses.get('root', {}), statuses.get('base', {})
    return [
        check for check, status in root.items()
        if status is CheckStatus.ABSENT and check in base and base[check] is not CheckStatus.ABSENT
    ]


def absent_on_root(rows: EvidenceRows) -> list[str]:
    if not rows.scans:
        return no_rows('merge_scan')
    with_base = [row.record for row in rows.scans if {'root', 'base'} <= {tree.tree for tree in row.record.trees}]
    checks = Counter(check_label(check) for scan in with_base for check in absent_on_root_present_on_base(scan))
    return [f'{INDENT}{len(with_base)} of {len(rows.scans)} scans had a base tree', *tally(checks)]


def plans_of(rows: EvidenceRows) -> list[MergeObservationRecord]:
    return [row.record for row in rows.observations if row.record.rule_plan is not None]


def rates(rows: EvidenceRows) -> list[str]:
    """The rates the newest plan used, as the lane fitted them, each with its n."""
    plans = [observation.rule_plan for observation in plans_of(rows) if observation.rule_plan is not None]
    if not plans:
        return no_rows('rule_plan')
    newest = plans[-1].rates
    return [
        f'{INDENT}defect_rate {newest.defect_rate:.3f} (n {newest.n.defect_rate})',
        f'{INDENT}cleared_defect_rate {newest.cleared_defect_rate:.3f} (n {newest.n.cleared_defect_rate})',
        f'{INDENT}unscannable_share {newest.unscannable_share:.3f} (n {newest.n.unscannable_share})',
        f'{INDENT}scan_tree_cost {newest.scan_tree_cost:.3f} (n {newest.n.scan_tree_cost})',
        f'{INDENT}from {len(plans)} plans',
    ]


#: Upper edges of the ten equal-width predicted-pass bins (PRD open question 4); 1.0 falls in the last.
BIN_EDGES = tuple(edge / 10 for edge in range(1, 10))


def plan_is_the_batch(observation: MergeObservationRecord) -> bool:
    """The plan's members are the verified tree's own members: the build was not cut short."""
    plan, tree = observation.rule_plan, observation.tree
    return plan is not None and tree is not None and (
        {member.request_id for member in plan.members} == {member.request_id for member in tree.own_members}
    )


def bin_line(index: int, binned: Sequence[MergeObservationRecord]) -> str:
    label = f'[{index / 10:.1f}, {(index + 1) / 10:.1f}{"]" if index == len(BIN_EDGES) else ")"}'
    if not binned:
        return f'{INDENT}{label}  n 0'
    predicted = sum(observation.rule_plan.pass_chance for observation in binned if observation.rule_plan is not None)
    passed = sum(1 for observation in binned if observation.facts.evidence is Evidence.PASS)
    return (
        f'{INDENT}{label}  n {len(binned)}  mean predicted {predicted / len(binned):.2f}  '
        f'observed pass {passed / len(binned):.2f}'
    )


def predicted_pass(rows: EvidenceRows) -> list[str]:
    """Each planned batch's predicted pass chance against its verdict, in ten bins; a batch cut short is counted apart."""
    plans = plans_of(rows)
    if not plans:
        return no_rows('rule_plan')
    judged_plans = [observation for observation in plans if observation.facts.evidence is not Evidence.NONE]
    bins: list[list[MergeObservationRecord]] = [[] for _ in range(len(BIN_EDGES) + 1)]
    for observation in filter(plan_is_the_batch, judged_plans):
        if observation.rule_plan is not None:
            bins[bisect.bisect_right(BIN_EDGES, observation.rule_plan.pass_chance)].append(observation)
    differs = len(judged_plans) - sum(map(len, bins))
    return [
        *(bin_line(index, binned) for index, binned in enumerate(bins)),
        f'{INDENT}plan differs from the verified batch: {differs}',
    ]


def last_passed(rows: EvidenceRows) -> dict[tuple[str | None, str | None], datetime]:
    """The newest passing verify of each (task, tip) it had as an own member."""
    latest: dict[tuple[str | None, str | None], datetime] = {}
    for row in rows.observations:
        if row.record.facts.evidence is Evidence.PASS and row.record.tree is not None:
            for member in row.record.tree.own_members:
                key = (member.task_id, member.tip)
                latest[key] = max(row.at, latest.get(key, row.at))
    return latest


def culprits_returned(rows: EvidenceRows) -> list[str]:
    """Convicted requests whose task came back at the same tip and passed; one with no recorded tip is untracked."""
    if not rows.scans:
        return no_rows('merge_scan')
    culprits = list({culprit.request_id: culprit for culprit in reversed(judged(rows, MemberVerdict.CULPRIT))}.values())
    tracked = [culprit for culprit in culprits if culprit.tip is not None]
    passed = last_passed(rows)
    returned = sorted(
        str(culprit.task_id) for culprit in tracked
        if passed.get((culprit.task_id, culprit.tip), culprit.at) > culprit.at
    )
    lines = [f'{INDENT}{len(returned)} of {len(culprits)} culprits' + (f': {", ".join(returned)}' if returned else '')]
    untracked = len(culprits) - len(tracked)
    return lines + ([f'{INDENT}untracked, no tip or no observation tree: {untracked}'] if untracked else [])


def last_convicted(rows: EvidenceRows) -> dict[tuple[str, str | None], datetime]:
    """The newest scan that named each (request id, tip) culprit."""
    latest: dict[tuple[str, str | None], datetime] = {}
    for culprit in judged(rows, MemberVerdict.CULPRIT):
        key = (culprit.request_id, culprit.tip)
        latest[key] = max(culprit.at, latest.get(key, culprit.at))
    return latest


def cleared_later_culprit(rows: EvidenceRows) -> list[str]:
    """Cleared (request id, tip) pairs a later scan named culprit at the same tip; one with no recorded tip never matches."""
    cleared = cleared_facts(rows)
    if not cleared:
        return no_rows('cleared')
    convicted_at = last_convicted(rows)
    convicted = sorted({
        request_id for (request_id, tip), at in cleared.items()
        if tip is not None and convicted_at.get((request_id, tip), at) > at
    })
    return [f'{INDENT}{len(convicted)} of {len(cleared)} cleared' + (f': {", ".join(convicted)}' if convicted else '')]


def verify_seconds(rows: EvidenceRows) -> list[tuple[int, float, bool]]:
    """(own-member count, seconds, torn down by a cascade) of each verdict and each timed cancel whose size is recorded."""
    verified = [
        (size, row.record.facts.duration_secs, False)
        for row in rows.observations if (size := own_member_count(row.record)) is not None
    ]
    cancelled = [
        (cancel.batch_size, cancel.elapsed_ms / 1000, cancel.cause is VerifyCancelCause.CASCADE)
        for cancel in (row.record for row in rows.cancels)
        if cancel.batch_size is not None and cancel.elapsed_ms is not None
    ]
    return verified + cancelled


def torn_down(rows: EvidenceRows) -> list[str]:
    """Per batch size, the verify seconds a head-failure cascade cancelled over all verify seconds spent at that size.

    With no cancel of a recorded size the torn-down seconds are unknown, not zero, so no share is printed.
    """
    if not rows.cancels:
        return no_rows('merge_verify_cancelled')
    not_recorded = sum(1 for row in rows.cancels if row.record.batch_size is None)
    unsized = [f'{INDENT}size not recorded: {not_recorded}'] if not_recorded else []
    if not_recorded == len(rows.cancels):
        return no_rows('sized merge_verify_cancelled') + unsized
    spent = verify_seconds(rows)
    lines = []
    for size in sorted({size for size, _secs, _torn in spent}):
        of_size = [(secs, torn) for at_size, secs, torn in spent if at_size == size]
        total = sum(secs for secs, _torn in of_size)
        torn = sum(secs for secs, was_torn in of_size if was_torn)
        lines.append(
            f'{INDENT}{size} own members: {torn:.1f}s of {total:.1f}s torn down '
            f'({f"{torn / total:.2f}" if total else "-"}), n {len(of_size)}'
        )
    return lines + unsized


def builds_cut_short(rows: EvidenceRows) -> list[str]:
    """Chained builds (two or more reserved) that merged fewer than they reserved, by why they stopped."""
    builds = [row.record.chain_build for row in rows.observations if row.record.chain_build is not None]
    if not builds:
        return no_rows('chain_build')
    chained = [build for build in builds if build.reserved >= 2]
    cut = [build for build in chained if build.built < build.reserved]
    reasons = Counter(build.truncated_reason or 'no reason recorded' for build in cut)
    return [f'{INDENT}{len(cut)} of {len(chained)} chained builds cut short', *tally(reasons)]


def queue_depth_by_day(rows: EvidenceRows) -> list[str]:
    """merge_lane_throughput's heartbeat depth, per UTC day."""
    if not rows.heartbeats:
        return no_rows('merge_heartbeat')
    return [
        f'{INDENT}{day.isoformat()}  {figures(mlt.compute_queue_depth(heartbeats), "")}'
        for day, heartbeats in per_day(rows.heartbeats)
    ]


def queue_wait_by_day(rows: EvidenceRows) -> list[str]:
    """merge_lane_throughput's queue wait of the landings, per UTC day of the landing, in minutes."""
    if not rows.finalized:
        return no_rows('merge_finalized')
    lines = []
    for day, finalized in per_day(rows.finalized):
        lo = datetime.combine(day, time(), UTC)
        lead = mlt.compute_lead_time(rows.queued, rows.dequeued, rows.verifies, finalized, lo, lo + timedelta(days=1))
        lines.append(f'{INDENT}{day.isoformat()}  {figures(lead["wait"], "min")}')
    return lines


@dataclass(frozen=True)
class Section:
    title: str
    lines: Callable[[EvidenceRows], list[str]]


SECTIONS = (
    Section('verifies per landing by day', verifies_per_landing),
    Section('batch sizes', batch_sizes),
    Section('red batches', red_batches),
    Section('seconds per scanned tree', seconds_per_scanned_tree),
    Section('scan queue waits', scan_queue_waits),
    Section('time in scan', time_in_scan),
    Section('scans that settled nothing', scans_that_settled_nothing),
    Section('absent on root, present on base', absent_on_root),
    Section('rates', rates),
    Section('predicted pass against verdict', predicted_pass),
    Section('culprits returned unchanged and passed', culprits_returned),
    Section('cleared members later named culprit', cleared_later_culprit),
    Section('verify time torn down behind a red batch, by batch size', torn_down),
    Section('builds cut short', builds_cut_short),
    Section('queue depth by day', queue_depth_by_day),
    Section('queue wait by day', queue_wait_by_day),
)


def _skipped_line(skipped: Mapping[str, int] | None) -> str:
    counted = sorted((event_type, count) for event_type, count in (skipped or {}).items() if count)
    listed = ', '.join(f'{event_type} {count}' for event_type, count in counted)
    return f'rows skipped, undecodable: {listed or "none"}'


def render(rows: EvidenceRows, *, source: str) -> str:
    lo, hi = rows.window
    lines = [f'merge evidence readout: window {lo.isoformat()} .. {hi.isoformat()}, {source}', _skipped_line(rows.skipped)]
    for section in SECTIONS:
        lines.append(f'{SECTION_PREFIX}{section.title}')
        lines.extend(section.lines(rows))
    return '\n'.join(lines)


# ---------------------------------------------------------------------------
# The read-only rim
# ---------------------------------------------------------------------------


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0] if __doc__ else None)
    parser.add_argument(
        '--window', default='7d', metavar='SPEC',
        help=f'{WINDOW_GRAMMAR}, half-open (default 7d)',
    )
    parser.add_argument('--project-root', help="the project whose runs.db is read (default: this checkout's main)")
    parser.add_argument('--db', help='an events db to read instead of the project\'s runs.db')
    return parser


def _connect_ro(path: Path) -> sqlite3.Connection:
    """Open *path* read-only: a write fails loudly and a wrong path raises instead of creating a db."""
    return sqlite3.connect(f'file:{path}?mode=ro', uri=True)


def _fault(message: object) -> int:
    print(message, file=sys.stderr)
    return EXIT_FAULT


def _db_path(args: argparse.Namespace) -> Path:
    if args.db:
        return Path(args.db).resolve()
    return runs_db(mlt.resolve_project_roots([args.project_root] if args.project_root else None)[0])


def main(argv: Sequence[str], now: datetime | None = None) -> int:
    args = build_parser().parse_args(argv)
    try:
        window = parse_window(args.window, now or datetime.now(UTC))
    except argparse.ArgumentTypeError as exc:
        return _fault(exc)
    db = _db_path(args)
    try:
        with closing(_connect_ro(db)) as conn:
            rows = load_rows(conn, window)
    except sqlite3.Error as exc:
        return _fault(f'events db read failed: {db}: {exc}')
    print(render(rows, source=f'runs.db {db}'))
    return 0


if __name__ == '__main__':
    sys.exit(main(sys.argv[1:]))
