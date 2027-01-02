#!/usr/bin/env python3
"""Read-only readout of the merge lane's batch evidence (plans/merge-pool-batches-prd.md task ε, sections 8 and 9).

Reads a window of an orchestrator runs.db: the merge_observation,
merge_batch_state, merge_scan, merge_verify_cancelled and merge_lineage_shadow
rows, each through the decoder its writer owns, the lane's verifies as
scripts/_merge_verify_runs.py reads them, and the known-red book's rows
(plans/rotating-merge-test-schedule-prd.md §6.12 row 3), decoded here into
typed records. The batch caps come from the project's own config. A landing's
queue and verify rows are read from WAIT_LOOKBACK before the window, so that
one early in the window finds them; every other figure counts the window's rows.

It prints, in this order:
- the figures PRD section 9 names;
- what the re-read of gate 11058 (task 15776) reads beside them: waiting, depth
  at dispatch and the cap share, what the fallback cost, and verify seconds by
  ending and by host. The triggers these are compared with are in
  plans/merge-batches-phase2-decision-2026-12-31.md;
- the known-red figures;
- the lineage shadow's (task 13293), which price option C of
  plans/merge-lane-verify-base-class-2026-12-08.md, and the verifies a cascade
  cancelled or threw away.

A figure whose count is not plain from its title opens with its counting rule.
A section with no rows of its kind prints ``no <kind> rows yet``, which is not
a zero count.

Usage:
    merge_evidence_readout.py [--window SPEC] [--project-root ROOT] [--db PATH]

SPEC is the shared grammar scripts/_report_stats.py::WINDOW_GRAMMAR. One run
reads one project, so a per-project figure is one run per --project-root: the
re-read runs it once for dark-factory and once for reify.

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
from dataclasses import dataclass, field
from datetime import UTC, date, datetime, time, timedelta
from functools import cached_property
from pathlib import Path
from typing import Any, Generic, TypeVar

import _checkout as _checkout
import merge_lane_throughput as mlt
import yaml
from _merge_verify_runs import Verdict, VerifyRun, first_queued, read_verify_runs
from _report_stats import WINDOW_GRAMMAR, parse_instant, parse_window
from merge_lane_throughput import _series
from orchestrator.config import PROJECT_CONFIG_FILENAME, OrchestratorConfig, YamlSettingsSource
from orchestrator.event_store import EventType
from orchestrator.merge_evidence_config import MergeEvidenceConfig
from orchestrator.merge_lane import wire
from orchestrator.merge_lane.batch_rule import Caps, RulePlan
from orchestrator.merge_lane.batch_state import ChangeRow, RowChange, read_change_row
from orchestrator.merge_lane.culprit_scan import CheckStatus, MemberVerdict, ScanOutcome
from orchestrator.merge_lane.known_red import ArmSource
from orchestrator.merge_lane.lineage_shadow import (
    BaseChoiceDifference,
    CascadeDifference,
    Chooser,
    DeathDifference,
    LaunchDifference,
    NotJudgedFinding,
    ShadowRow,
    ShadowSite,
    read_merge_lineage_shadow,
)
from orchestrator.merge_lane.observation import MergeObservationRecord, read_merge_observation
from orchestrator.merge_lane.scan_lane import MergeScanRecord, read_merge_scan
from orchestrator.merge_lane.tested_tree import TreeMember
from orchestrator.merge_lane.verify_cancellation import (
    VerifyCancelCause,
    VerifyCancelRecord,
    read_merge_verify_cancelled,
)
from orchestrator.merge_test_schedule.leaks import LeakClass, LeakTransition
from shared.merge_evidence import Check, Evidence, NoEvidence
from shared.project_layout import runs_db
from shared.runs_read.events import MalformedEventRow
from shared.yaml_memo import load_yaml_file

EXIT_FAULT = 2
#: How long before the window a request that landed in it may have been queued and first verified.
WAIT_LOOKBACK = timedelta(days=7)
#: The fallback of a red batch with no new member: the lane sends none of its members alone, so no row names a reason.
ALL_CLEARED = 'all members cleared'
SECTION_PREFIX = '-- '
INDENT = '  '

RecordT = TypeVar('RecordT')
BodyT = TypeVar('BodyT')
Event = dict[str, Any]


@dataclass(frozen=True)
class Stamped(Generic[RecordT]):
    """A decoded row with its events-table timestamp and task id."""

    at: datetime
    record: RecordT
    task_id: str | None = None


@dataclass(frozen=True)
class OverKnownRed:
    """A merge_verify row's verdict and the known-red checks it passed over."""

    passed: bool
    test_ids: tuple[str, ...]
    overflow: int


@dataclass(frozen=True)
class ReleaseRow:
    """A merge_main_red_release row: which path released the request, and its release count."""

    source: ArmSource
    release_count: int


@dataclass(frozen=True)
class LeakEventRow:
    """A merge_schedule_leak row: its transition, class and the causing landing's task."""

    transition: LeakTransition
    leak_class: LeakClass
    cause_task_id: str | None


def read_over_known_red(data: object) -> OverKnownRed:
    row = wire.mapping(data, '')
    over = wire.mapping(wire.field(row, '', 'over_known_red', dict), 'over_known_red')
    checks = wire.field(over, 'over_known_red', 'checks', list)
    test_ids = tuple(
        wire.field(wire.mapping(check, f'over_known_red.checks[{i}]'), f'over_known_red.checks[{i}]', 'test_id', str)
        for i, check in enumerate(checks)
    )
    return OverKnownRed(
        passed=wire.field(row, '', 'passed', bool), test_ids=test_ids,
        overflow=wire.field(over, 'over_known_red', 'overflow', int),
    )


def read_release_row(data: object) -> ReleaseRow:
    row = wire.mapping(data, '')
    return ReleaseRow(
        source=wire.member(ArmSource, row, '', 'source'), release_count=wire.field(row, '', 'release_count', int),
    )


def read_leak_event_row(data: object) -> LeakEventRow:
    row = wire.mapping(data, '')
    return LeakEventRow(
        transition=wire.member(LeakTransition, row, '', 'transition'),
        leak_class=wire.member(LeakClass, row, '', 'leak_class'),
        cause_task_id=wire.field(row, '', 'cause_task_id', str, optional=True),
    )


@dataclass(frozen=True)
class EvidenceRows:
    """Every row the readout reads, decoded; ``skipped`` counts the undecodable rows per event type.

    ``first_queued`` and ``runs_since_lookback`` reach WAIT_LOOKBACK before the
    window; every other field holds the window's rows alone. ``caps`` are the
    ones the project's config holds now, which no row records.
    """

    window: tuple[datetime, datetime]
    caps: Caps
    observations: tuple[Stamped[MergeObservationRecord], ...] = ()
    changes: tuple[Stamped[ChangeRow], ...] = ()
    scans: tuple[Stamped[MergeScanRecord], ...] = ()
    cancels: tuple[Stamped[VerifyCancelRecord], ...] = ()
    lineage: tuple[Stamped[ShadowRow], ...] = ()
    heartbeats: tuple[Event, ...] = ()
    verifies: tuple[Event, ...] = ()
    finalized: tuple[Event, ...] = ()
    over_known_red: tuple[Stamped[OverKnownRed], ...] = ()
    releases: tuple[Stamped[ReleaseRow], ...] = ()
    leaks: tuple[Stamped[LeakEventRow], ...] = ()
    first_queued: Mapping[str, datetime] = field(default_factory=dict)
    runs_since_lookback: tuple[VerifyRun, ...] = ()
    skipped: Mapping[str, int] | None = None

    @cached_property
    def runs(self) -> tuple[VerifyRun, ...]:
        """The verifies that ended inside the window."""
        lo, hi = self.window
        return tuple(run for run in self.runs_since_lookback if lo <= run.ended_at < hi)

    def changes_of(self, *changes: RowChange) -> list[Stamped[ChangeRow]]:
        return [row for row in self.changes if row.record.change in changes]

    def observation_of(self, observation_id: str) -> MergeObservationRecord | None:
        """The newest merge_observation row of *observation_id*."""
        return self._observations_by_id.get(observation_id)

    def scan_of(self, observation_id: str) -> MergeScanRecord | None:
        """The newest merge_scan row of *observation_id*."""
        return self._scans_by_id.get(observation_id)

    def fallback_of(self, red_set: str) -> str | None:
        """The fallback the red batch *red_set* took: its 'alone' row's reason, or ALL_CLEARED on an 'uncleared' row only."""
        return self._fallback_reasons.get(red_set)

    @cached_property
    def _observations_by_id(self) -> Mapping[str, MergeObservationRecord]:
        return {row.record.observation_id: row.record for row in self.observations}

    @cached_property
    def _scans_by_id(self) -> Mapping[str, MergeScanRecord]:
        return {row.record.observation_id: row.record for row in self.scans}

    @cached_property
    def _fallback_reasons(self) -> Mapping[str, str]:
        found: dict[str, str] = {}
        for row in self.changes_of(RowChange.ALONE):
            if row.record.red_set is not None and row.record.alone_reason is not None:
                found.setdefault(row.record.red_set, row.record.alone_reason)
        for row in self.changes_of(RowChange.UNCLEARED):
            if row.record.red_set is not None:
                found.setdefault(row.record.red_set, ALL_CLEARED)
        return found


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
            rows.append(Stamped(at, record, event.get('task_id')))
    return tuple(rows), len(events) - len(rows)


def load_rows(conn: sqlite3.Connection, window: tuple[datetime, datetime], caps: Caps) -> EvidenceRows:
    lo, hi = window

    def load(event_type: EventType, since: datetime = lo) -> list[Event]:
        return mlt.load_events(conn, event_type.value, since, hi)

    observations, skipped_observations = _decoded(load(EventType.merge_observation), read_merge_observation)
    changes, skipped_changes = _decoded(load(EventType.merge_batch_state), read_change_row)
    scans, skipped_scans = _decoded(load(EventType.merge_scan), read_merge_scan)
    cancels, skipped_cancels = _decoded(load(EventType.merge_verify_cancelled), read_merge_verify_cancelled)
    lineage, skipped_lineage = _decoded(load(EventType.merge_lineage_shadow), read_merge_lineage_shadow)
    verifies = tuple(load(EventType.merge_verify))
    over_known_red, skipped_over = _decoded(
        [event for event in verifies if 'over_known_red' in (event.get('data') or {})], read_over_known_red,
    )
    releases, skipped_releases = _decoded(load(EventType.merge_main_red_release), read_release_row)
    leaks, skipped_leaks = _decoded(load(EventType.merge_schedule_leak), read_leak_event_row)
    heartbeats = tuple(load(EventType.merge_heartbeat))
    lookback = lo - WAIT_LOOKBACK
    queued = load(EventType.merge_queued, lookback)
    return EvidenceRows(
        window=window, caps=caps,
        observations=observations, changes=changes, scans=scans, cancels=cancels, lineage=lineage,
        heartbeats=heartbeats, verifies=verifies,
        finalized=tuple(load(EventType.merge_finalized)),
        over_known_red=over_known_red, releases=releases, leaks=leaks,
        first_queued=first_queued(queued),
        runs_since_lookback=read_verify_runs(
            load(EventType.merge_verify, lookback), load(EventType.merge_verify_cancelled, lookback),
            queued=queued, heartbeats=heartbeats,
        ),
        skipped={
            EventType.merge_verify.value: skipped_over,
            EventType.merge_main_red_release.value: skipped_releases,
            EventType.merge_schedule_leak.value: skipped_leaks,
            EventType.merge_observation.value: skipped_observations,
            EventType.merge_batch_state.value: skipped_changes,
            EventType.merge_scan.value: skipped_scans,
            EventType.merge_verify_cancelled.value: skipped_cancels,
            EventType.merge_lineage_shadow.value: skipped_lineage,
        },
    )


# ---------------------------------------------------------------------------
# The sections: each EvidenceRows -> its lines.
# ---------------------------------------------------------------------------


def no_rows(kind: str) -> list[str]:
    return [f'{INDENT}no {kind} rows yet']


def counted_section(rule: str, figures: Callable[[EvidenceRows], list[str]]) -> Callable[[EvidenceRows], list[str]]:
    """A section printing *rule*, how its figures are counted, and then *figures*."""
    def lines(rows: EvidenceRows) -> list[str]:
        return [f'{INDENT}counting: {rule}', *figures(rows)]
    return lines


def counted_apart(label: str, count: int) -> list[str]:
    """The line of *count* rows a figure leaves out, and nothing when it leaves out none."""
    return [f'{INDENT}{label}: {count}'] if count else []


def percent(part: float, whole: float) -> str:
    return f'{part / whole:.1%}' if whole else '-'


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


def tally(counts: Counter[str], *, depth: int = 2) -> list[str]:
    """One line per label, indented *depth* steps, the most frequent first."""
    return [f'{INDENT * depth}{label}: {count}' for label, count in sorted(counts.items(), key=lambda kv: (-kv[1], kv[0]))]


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
    """Where a red batch went: its scan's end, else the fallback it took, else nowhere recorded."""
    scan = rows.scan_of(observation_id)
    if scan is not None:
        return scan_route(scan)
    reason = rows.fallback_of(observation_id)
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
    """(own-member count, seconds, cancelled by a cascade) of each verdict and each timed cancel whose size is recorded."""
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


def cascade_cancelled_by_size(rows: EvidenceRows) -> list[str]:
    """Per batch size, the verify seconds a head-failure cascade cancelled over all verify seconds spent at that size.

    The size is the cancelled verify's own; no cancel row records how many
    requests the failed head held. With no cancel of a recorded size the
    cancelled seconds are unknown, not zero, so no share is printed.
    """
    if not rows.cancels:
        return no_rows('merge_verify_cancelled')
    not_recorded = sum(1 for row in rows.cancels if row.record.batch_size is None)
    unsized = [f'{INDENT}size not recorded: {not_recorded}'] if not_recorded else []
    if not_recorded == len(rows.cancels):
        return no_rows('sized merge_verify_cancelled') + unsized
    spent = verify_seconds(rows)
    lines = []
    for size in sorted({size for size, _secs, _by_cascade in spent}):
        of_size = [(secs, by_cascade) for at_size, secs, by_cascade in spent if at_size == size]
        total = sum(secs for secs, _by_cascade in of_size)
        cancelled = sum(secs for secs, by_cascade in of_size if by_cascade)
        lines.append(
            f'{INDENT}{size} own members: {cancelled:.1f}s of {total:.1f}s cancelled by a cascade '
            f'({f"{cancelled / total:.2f}" if total else "-"}), n {len(of_size)}'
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


@dataclass(frozen=True)
class LandingWait:
    """A landing, and its request's minutes from its first queue row; each None where a row it needs was not found."""

    landed_at: datetime
    to_first_verify: float | None
    to_landed: float | None


RULE_TO_FIRST_VERIFY = (
    "per landing, keyed by request id, batch followers included: minutes from the request's first merge_queued row "
    'to the start of the first verify that names it, completed or cancelled, where a verify starts its recorded '
    f'duration before its row; queue and verify rows are read from {WAIT_LOOKBACK.days} days before the window; '
    "a cancelled batch's row names only its owner, so a follower's first verify may be dated late"
)
RULE_TO_LANDED = (
    "per landing, keyed by request id, batch followers included: minutes from the request's first merge_queued row, "
    f'read from {WAIT_LOOKBACK.days} days before the window, to the landing'
)


def first_verify_starts(runs: Iterable[VerifyRun]) -> dict[str, datetime]:
    starts: dict[str, datetime] = {}
    for run in runs:
        for request_id in run.request_ids:
            starts[request_id] = min(run.started_at, starts.get(request_id, run.started_at))
    return starts


def minutes_between(start: datetime | None, end: datetime | None) -> float | None:
    return None if start is None or end is None else (end - start).total_seconds() / 60


def landing_waits(rows: EvidenceRows) -> list[LandingWait]:
    verify_starts = first_verify_starts(rows.runs_since_lookback)
    waits = []
    for event in rows.finalized:
        landed_at, data = parse_instant(event['timestamp']), event['data']
        if landed_at is not None and data.get('state') == 'done':
            queued_at = rows.first_queued.get(data.get('request_id'))
            waits.append(LandingWait(
                landed_at,
                to_first_verify=minutes_between(queued_at, verify_starts.get(data.get('request_id'))),
                to_landed=minutes_between(queued_at, landed_at),
            ))
    return waits


def minutes_by_day(waits: Sequence[tuple[datetime, float]]) -> list[str]:
    """The (landing, minutes) pairs per UTC day of the landing, oldest day first, then over the whole window."""
    days: dict[date, list[float]] = defaultdict(list)
    for landed_at, minutes in waits:
        days[landed_at.date()].append(minutes)
    lines = [f'{INDENT}{day.isoformat()}  {figures(_series(of_day), "min")}' for day, of_day in sorted(days.items())]
    return [*lines, f'{INDENT}overall  {figures(_series([minutes for _at, minutes in waits]), "min")}']


def queued_to_first_verify(rows: EvidenceRows) -> list[str]:
    if not rows.finalized:
        return no_rows('merge_finalized')
    waits = landing_waits(rows)
    unqueued = sum(1 for wait in waits if wait.to_landed is None)
    found = [(wait.landed_at, wait.to_first_verify) for wait in waits if wait.to_first_verify is not None]
    return [
        *minutes_by_day(found),
        *counted_apart('no verify that names them', len(waits) - unqueued - len(found)),
        *counted_apart('no merge_queued row', unqueued),
    ]


def queued_to_landed(rows: EvidenceRows) -> list[str]:
    if not rows.finalized:
        return no_rows('merge_finalized')
    waits = landing_waits(rows)
    found = [(wait.landed_at, wait.to_landed) for wait in waits if wait.to_landed is not None]
    return [*minutes_by_day(found), *counted_apart('no merge_queued row', len(waits) - len(found))]


@dataclass(frozen=True)
class SizedDispatch:
    """A verify the batch rule sized: how many requests it could take, and its plan, None where no observation holds one."""

    available: int
    plan: RulePlan | None


RULE_AVAILABLE = (
    'per completed verify the batch rule sized: available is the dispatching request plus the chainable ones queued '
    "behind it, and taken is the members of the rule's plan; a cap is reached when the plan holds that many new "
    "members, or that many members in all, against the caps the project's config holds now, which may not be those "
    'of the dispatch; a cancelled verify records neither figure and is not counted'
)


def sized_dispatches(rows: EvidenceRows) -> list[SizedDispatch]:
    plans = {row.record.merge_commit: row.record.rule_plan for row in rows.observations}
    found = []
    for data in (event['data'] for event in rows.verifies):
        reason = data.get('chain_depth_reason')
        available = reason.get('queue_depth') if isinstance(reason, Mapping) else None
        if isinstance(available, int):
            found.append(SizedDispatch(available, plans.get(data.get('merge_sha'))))
    return found


def reaches_a_cap(plan: RulePlan, caps: Caps) -> bool:
    return plan.new >= caps.max_fresh or len(plan.members) >= caps.max_total


def available_and_taken(rows: EvidenceRows) -> list[str]:
    dispatches = sized_dispatches(rows)
    if not dispatches:
        return no_rows('chain_depth_reason merge_verify')
    planned = [(dispatch.available, dispatch.plan) for dispatch in dispatches if dispatch.plan is not None]
    deep = sum(1 for dispatch in dispatches if dispatch.available >= 2)
    capped = sum(1 for _available, plan in planned if reaches_a_cap(plan, rows.caps))
    return [
        f'{INDENT}two or more available: {deep} of {len(dispatches)} ({percent(deep, len(dispatches))})',
        f'{INDENT}reached a cap ({rows.caps.max_fresh} new, {rows.caps.max_total} in all): '
        f'{capped} of {len(planned)} ({percent(capped, len(planned))})',
        *tally(Counter(f'available {available}, taken {len(plan.members)}' for available, plan in planned), depth=1),
        *counted_apart('plan not recorded', len(dispatches) - len(planned)),
    ]


@dataclass(frozen=True)
class Fallback:
    """A red batch whose members went back to be verified again, and the completed verifies that followed it up."""

    red_at: datetime
    reason: str
    members: frozenset[str]
    follow_ups: tuple[VerifyRun, ...]


RULE_FOLLOW_UPS = (
    'per red batch no scan took, whose new members an alone row sent to verify alone or whose cleared members an '
    'uncleared row made new again: the completed verifies that ended after the red verdict and inside the window, name '
    "one of the batch's own members and ran on another commit; each counts once, under the earliest red batch that "
    'held one of its requests; a cancelled verify is not counted'
)


def fallbacks(rows: EvidenceRows) -> list[Fallback]:
    """Each red batch that took the fallback, oldest first; a follow-up an earlier batch took is not taken again."""
    found: list[Fallback] = []
    taken: set[VerifyRun] = set()
    for red in sorted(red_batches_of(rows), key=lambda row: row.at):
        reason, tree = rows.fallback_of(red.record.observation_id), red.record.tree
        if reason is None or tree is None:
            continue
        members = frozenset(member.request_id for member in tree.own_members)
        follow_ups = tuple(
            run for run in rows.runs
            if isinstance(run.ending, Verdict) and run.ended_at > red.at and run.merge_commit != red.record.merge_commit
            and not members.isdisjoint(run.request_ids) and run not in taken
        )
        taken.update(follow_ups)
        found.append(Fallback(red.at, reason, members, follow_ups))
    return found


def total_secs(runs: Iterable[VerifyRun]) -> float:
    return sum(run.secs for run in runs)


def follow_up_verifies(rows: EvidenceRows) -> list[str]:
    reds = red_batches_of(rows)
    if not reds:
        return no_rows('red merge_observation')
    took = fallbacks(rows)
    follow_ups = [run for fallback in took for run in fallback.follow_ups]
    return [
        f'{INDENT}{len(took)} of {len(reds)} red batches took the fallback: '
        f'{len(follow_ups)} follow-up verifies, {total_secs(follow_ups):.1f}s',
        *(
            f'{INDENT * 2}{fallback.red_at:%Y-%m-%dT%H:%MZ}  {fallback.reason}  members {len(fallback.members)}  '
            f'follow-ups {len(fallback.follow_ups)}  {total_secs(fallback.follow_ups):.1f}s'
            for fallback in took
        ),
    ]


RULE_BY_ENDING = (
    'completed plus cancelled verifies that ended inside the window: the seconds each ran, per ending, as a share of '
    "all of them; the passes a cascade threw away, by the cascade rows' rule, are green already; a verify still "
    'running when an orchestrator stopped has no row'
)
RULE_BY_HOST = (
    'the same verifies per host, and per ending under each host, as shares of the same total; an adoption cancel '
    "written before its row named the host is counted under the one its request's merge_heartbeat leases name"
)


def grouped(runs: Iterable[VerifyRun], label_of: Callable[[VerifyRun], str]) -> list[tuple[str, list[VerifyRun]]]:
    """*runs* under their labels, the label with the most seconds first."""
    groups: dict[str, list[VerifyRun]] = defaultdict(list)
    for run in runs:
        groups[label_of(run)].append(run)
    return sorted(groups.items(), key=lambda group: (-total_secs(group[1]), group[0]))


def seconds_line(label: str, runs: Sequence[VerifyRun], whole: float, *, depth: int = 1) -> str:
    secs = total_secs(runs)
    return f'{INDENT * depth}{label}: {secs:.1f}s ({percent(secs, whole)}), n {len(runs)}'


def ending_label(run: VerifyRun) -> str:
    return run.ending.value


def thrown_away_line(rows: EvidenceRows, whole: float) -> list[str]:
    """The window's green seconds a cascade threw away; nothing when the shadow that records them wrote no row."""
    if not rows.lineage:
        return []
    thrown_away = {run for _at, run in thrown_away_passes(rows)}
    return [seconds_line('of green, thrown away by a cascade', [run for run in rows.runs if run in thrown_away], whole)]


def seconds_by_ending(rows: EvidenceRows) -> list[str]:
    untimed = counted_apart('not timed', len(rows.verifies) + len(rows.cancels) - len(rows.runs))
    if not rows.runs:
        return no_rows('timed merge_verify') + untimed
    total, landings = total_secs(rows.runs), sum(landings_by_day(rows).values())
    per_landing = f'{total / 3600 / landings:.2f} h' if landings else '-'
    return [
        f'{INDENT}total: {total:.1f}s, n {len(rows.runs)}',
        f'{INDENT}per landing: {per_landing} over {landings} landings',
        *(seconds_line(ending, runs, total) for ending, runs in grouped(rows.runs, ending_label)),
        *thrown_away_line(rows, total),
        *untimed,
    ]


def seconds_by_host(rows: EvidenceRows) -> list[str]:
    if not rows.runs:
        return no_rows('timed merge_verify')
    total = total_secs(rows.runs)
    lines = []
    for host, on_host in grouped(rows.runs, lambda run: run.host or 'host not recorded'):
        lines.append(seconds_line(host, on_host, total))
        lines += [seconds_line(ending, runs, total, depth=2) for ending, runs in grouped(on_host, ending_label)]
    return lines


# ---------------------------------------------------------------------------
# The known-red book's sections (rotating-schedule PRD 6.12 row 3).
# ---------------------------------------------------------------------------


def passed_over_known_red(rows: EvidenceRows) -> list[str]:
    """The passed verifies that passed over a known-red check, and how often each check was passed over."""
    over = [row.record for row in rows.over_known_red if row.record.passed and (row.record.test_ids or row.record.overflow)]
    if not over:
        return no_rows('over_known_red merge_verify')
    lines = [f'{INDENT}verifies {len(over)}', *tally(Counter(test_id for o in over for test_id in o.test_ids))]
    unlisted = sum(o.overflow for o in over)
    return [*lines, f'{INDENT * 2}not listed: {unlisted}'] if unlisted else lines


def known_red_releases(rows: EvidenceRows) -> list[str]:
    if not rows.releases:
        return no_rows('merge_main_red_release')
    return [
        f'{INDENT}by source', *tally(Counter(row.record.source.value for row in rows.releases)),
        f'{INDENT}by release count', *tally(Counter(str(row.record.release_count) for row in rows.releases)),
    ]


def classified_leaks(rows: EvidenceRows) -> list[LeakEventRow]:
    return [row.record for row in rows.leaks if row.record.transition is LeakTransition.CLASSIFIED]


def leaks_by_class(rows: EvidenceRows) -> list[str]:
    classified = classified_leaks(rows)
    if not classified:
        return no_rows('classified merge_schedule_leak')
    return tally(Counter(leak.leak_class.value for leak in classified), depth=1)


def causing_landings(rows: EvidenceRows) -> list[str]:
    """Each landed task a classified leak names as its causing landing: its rows and their classes."""
    by_task: dict[str, list[LeakEventRow]] = defaultdict(list)
    for leak in classified_leaks(rows):
        if leak.cause_task_id is not None:
            by_task[leak.cause_task_id].append(leak)
    if not by_task:
        return no_rows('cause_task_id merge_schedule_leak')
    return [
        f'{INDENT}task {task_id}: rows {len(leaks)}  classes {",".join(sorted({leak.leak_class.value for leak in leaks}))}'
        for task_id, leaks in sorted(by_task.items())
    ]


# ---------------------------------------------------------------------------
# The lineage shadow's sections (task 13293): each prints its counting rule first.
# ---------------------------------------------------------------------------

LINEAGE_KIND = EventType.merge_lineage_shadow.value

RULE_BY_WEEK = (
    'one row per distinct difference, not-judged judgement or failed hook (the shadow writes each '
    '(site, key) once while it remembers it), per site and finding, by the ISO week (UTC) of the row'
)
RULE_BASE_CHOICE = (
    "each heading counts distinct disagreements (the tip today named, today's reason, the lineage's tip "
    'and its owner) a base decision met, leaving out one only the verify-base detector met, which chooses '
    "no base; the lines under it count rows by chooser and today's reason, and the shadow writes one "
    'disagreement once per chooser, and for claim and dispatch once per request, so they can sum to more; '
    'a refusal of a lineage-live tip is today naming no tip where the lineage named one, and any other '
    'difference is today naming a tip the lineage judged dead, or another tip'
)
RULE_AFTER_DEATH = (
    'per death row, oldest first, each running dependent: seconds from the death row to the first '
    'merge_verify or merge_verify_cancelled row of its task at or after it, summed per cause and detail; '
    'each (task, verify end) counts once, under its earliest death row, and a later death row over the '
    'same verify end is counted apart; a dependent with no such row in the window is unmatched'
)
RULE_CASCADE = (
    "per cascade row whose torn-down verify held none of the failed head's commits, by the row's UTC day and "
    'ISO week: a verify cut off while it ran counts its elapsed seconds, and one that had already passed counts '
    'its own recorded duration, not the time it stood until the cascade; a dependent verify a cascade threw away '
    'after it passed has no row and is not counted'
)
RULE_LAUNCHES = (
    'one launch row per (request, base) launched on a base the lineage judges dead, '
    'by the cause of the nearest dead commit below that base'
)
RULE_NOT_JUDGED = 'one not_judged row per (site, reason, request, commit) the lineage left open, by reason'


def iso_week(at: datetime) -> tuple[int, int]:
    year, week = at.isocalendar()[:2]
    return year, week


def week_label(week: tuple[int, int]) -> str:
    return f'{week[0]}-W{week[1]:02d}'


def shadow_bodies(rows: EvidenceRows, kind: type[BodyT], site: ShadowSite | None = None) -> list[Stamped[BodyT]]:
    """The lineage rows at *site* (any site when None) whose body is a *kind*, stamped as their rows are."""
    return [
        Stamped(row.at, row.record.body, row.task_id) for row in rows.lineage
        if isinstance(row.record.body, kind) and (site is None or row.record.site is site)
    ]


def lineage_section(rule: str, figures: Callable[[EvidenceRows], list[str]]) -> Callable[[EvidenceRows], list[str]]:
    """A section printing *rule*, then *figures*: ``no ... rows yet`` with no shadow row, ``none`` when it found none."""
    def shadow_figures(rows: EvidenceRows) -> list[str]:
        if not rows.lineage:
            return no_rows(LINEAGE_KIND)
        return figures(rows) or [f'{INDENT}none']
    return counted_section(rule, shadow_figures)


def rows_by_week(rows: EvidenceRows) -> list[str]:
    weeks: dict[tuple[int, int], Counter[str]] = defaultdict(Counter)
    for row in rows.lineage:
        weeks[iso_week(row.at)][f'{row.record.site.value} {row.record.finding.value}'] += 1
    return [line for week, counts in sorted(weeks.items()) for line in (f'{INDENT}{week_label(week)}', *tally(counts))]


def base_choice_label(choice: BaseChoiceDifference) -> str:
    return f'{choice.chooser.value} {choice.today_reason}'


def disagreement(choice: BaseChoiceDifference) -> tuple[str | None, ...]:
    """What today's rule named and what the lineage named, whichever chooser and request asked."""
    return choice.today_tip, choice.today_reason, choice.lineage_tip, choice.lineage_owner


def base_choice_lines(title: str, choices: Sequence[BaseChoiceDifference]) -> list[str]:
    if not choices:
        return []
    decided = {disagreement(c) for c in choices if c.chooser is not Chooser.DETECTOR}
    return [f'{INDENT}{title}: {len(decided)}', *tally(Counter(base_choice_label(c) for c in choices))]


def base_choices(rows: EvidenceRows) -> list[str]:
    choices = [row.record for row in shadow_bodies(rows, BaseChoiceDifference, ShadowSite.BASE_CHOICE)]
    refused = [c for c in choices if c.today_tip is None and c.lineage_tip is not None]
    other = [c for c in choices if c.today_tip is not None or c.lineage_tip is None]
    return [*base_choice_lines('refused a lineage-live tip', refused), *base_choice_lines('other differences', other)]


def verify_ends(rows: EvidenceRows) -> dict[str, list[datetime]]:
    """Each task's merge_verify and merge_verify_cancelled row times, oldest first."""
    ends: dict[str, list[datetime]] = defaultdict(list)
    for event in rows.verifies:
        at, task_id = parse_instant(event.get('timestamp')), event.get('task_id')
        if at is not None and isinstance(task_id, str):
            ends[task_id].append(at)
    for row in rows.cancels:
        if row.task_id is not None:
            ends[row.task_id].append(row.at)
    return {task_id: sorted(times) for task_id, times in ends.items()}


def first_at_or_after(times: Sequence[datetime], at: datetime) -> datetime | None:
    index = bisect.bisect_left(times, at)
    return times[index] if index < len(times) else None


def death_label(death: DeathDifference) -> str:
    return death.cause.value if death.detail is None else f'{death.cause.value} {death.detail}'


def seconds_after_death(rows: EvidenceRows) -> list[str]:
    ends = verify_ends(rows)
    spent: dict[str, list[float]] = defaultdict(list)
    counted: set[tuple[str, datetime]] = set()
    unmatched = again = 0
    for death in sorted(shadow_bodies(rows, DeathDifference, ShadowSite.DEATH), key=lambda row: row.at):
        for dependent in (d for d in death.record.dependents if d.running):
            end = first_at_or_after(ends.get(dependent.task_id, ()), death.at)
            if end is None:
                unmatched += 1
            elif (dependent.task_id, end) in counted:
                again += 1
            else:
                counted.add((dependent.task_id, end))
                spent[death_label(death.record)].append((end - death.at).total_seconds())
    lines = [f'{INDENT}{label}: {sum(secs):.1f}s, n {len(secs)}' for label, secs in sorted(spent.items())]
    lines += [f'{INDENT}already counted under an earlier death: {again}'] if again else []
    return lines + ([f'{INDENT}unmatched: {unmatched}'] if unmatched else [])


def pass_thrown_away(rows: EvidenceRows, cascade: Stamped[CascadeDifference]) -> VerifyRun | None:
    """The newest green verify of the torn-down request that ended between its entry's start and the cascade."""
    torn_down = cascade.record
    if torn_down.running or torn_down.elapsed_secs is None:
        return None
    started_at = cascade.at - timedelta(seconds=torn_down.elapsed_secs)
    passes = (
        run for run in rows.runs_since_lookback
        if run.ending is Verdict.GREEN and torn_down.request_id in run.request_ids
        and started_at <= run.ended_at <= cascade.at
    )
    return max(passes, key=lambda run: run.ended_at, default=None)


def thrown_away_passes(rows: EvidenceRows) -> list[tuple[datetime, VerifyRun]]:
    """Each cascade that threw away a verify that had passed: the cascade's instant, and that verify."""
    cascades = shadow_bodies(rows, CascadeDifference, ShadowSite.CASCADE)
    return [(row.at, run) for row in cascades if (run := pass_thrown_away(rows, row)) is not None]


def seconds_by_week(label: str, spent: Sequence[tuple[datetime, float]]) -> list[str]:
    """The (instant, seconds) pairs under *label*: their total over how many UTC days, then each ISO week's."""
    weeks: dict[tuple[int, int], list[float]] = defaultdict(list)
    for at, secs in spent:
        weeks[iso_week(at)].append(secs)
    days = len({at.date() for at, _secs in spent})
    return [
        f'{INDENT}{label}: {sum(secs for _at, secs in spent):.1f}s, n {len(spent)}, '
        f'on {days} day{"" if days == 1 else "s"}',
        *(f'{INDENT * 2}{week_label(week)}  {sum(secs):.1f}s, n {len(secs)}' for week, secs in sorted(weeks.items())),
    ]


def cascade_seconds(rows: EvidenceRows) -> list[str]:
    torn_down = shadow_bodies(rows, CascadeDifference, ShadowSite.CASCADE)
    if not torn_down:
        return []
    running = [row for row in torn_down if row.record.running]
    timed = [(row.at, row.record.elapsed_secs) for row in running if row.record.elapsed_secs is not None]
    thrown_away = [(at, run.secs) for at, run in thrown_away_passes(rows)]
    return [
        *seconds_by_week('cancelled while running', timed),
        *seconds_by_week('passed, then thrown away', thrown_away),
        *counted_apart(
            'finished or not started, no passing verify found', len(torn_down) - len(running) - len(thrown_away),
        ),
        *counted_apart('elapsed not recorded', len(running) - len(timed)),
    ]


def launches_on_dead_bases(rows: EvidenceRows) -> list[str]:
    launches = shadow_bodies(rows, LaunchDifference, ShadowSite.LAUNCH)
    return tally(Counter(row.record.cause.value for row in launches), depth=1)


def not_judged(rows: EvidenceRows) -> list[str]:
    return tally(Counter(row.record.reason.value for row in shadow_bodies(rows, NotJudgedFinding)), depth=1)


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
    Section("verify time a cascade cancelled, by the cancelled batch's own size", cascade_cancelled_by_size),
    Section('builds cut short', builds_cut_short),
    Section('queue depth by day', queue_depth_by_day),
    Section('queued to first verify, by day of landing', counted_section(RULE_TO_FIRST_VERIFY, queued_to_first_verify)),
    Section('queued to landed, by day of landing', counted_section(RULE_TO_LANDED, queued_to_landed)),
    Section('requests available and taken at dispatch', counted_section(RULE_AVAILABLE, available_and_taken)),
    Section(
        'follow-up verifies of red batches that took the fallback',
        counted_section(RULE_FOLLOW_UPS, follow_up_verifies),
    ),
    Section('verify seconds by ending', counted_section(RULE_BY_ENDING, seconds_by_ending)),
    Section('verify seconds by host', counted_section(RULE_BY_HOST, seconds_by_host)),
    Section('verifies that passed over a known red', passed_over_known_red),
    Section('known-red releases, by source and by release count', known_red_releases),
    Section('leaks by class', leaks_by_class),
    Section('landed requests named as a causing landing', causing_landings),
    Section('lineage shadow rows by week', lineage_section(RULE_BY_WEEK, rows_by_week)),
    Section('base choices that differ from the lineage tip', lineage_section(RULE_BASE_CHOICE, base_choices)),
    Section('verify seconds run after a base died, by cause', lineage_section(RULE_AFTER_DEATH, seconds_after_death)),
    Section(
        'non-dependent verify seconds a cascade cancelled or threw away', lineage_section(RULE_CASCADE, cascade_seconds),
    ),
    Section('launches on a lineage-dead base', lineage_section(RULE_LAUNCHES, launches_on_dead_bases)),
    Section('not judged', lineage_section(RULE_NOT_JUDGED, not_judged)),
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
    parser.add_argument(
        '--project-root',
        help="the project whose runs.db and batch caps are read (default: this checkout's main)",
    )
    parser.add_argument('--db', help="an events db to read instead of the project's runs.db; the caps stay the project's")
    return parser


def _connect_ro(path: Path) -> sqlite3.Connection:
    """Open *path* read-only: a write fails loudly and a wrong path raises instead of creating a db."""
    return sqlite3.connect(f'file:{path}?mode=ro', uri=True)


def _fault(message: object) -> int:
    print(message, file=sys.stderr)
    return EXIT_FAULT


def project_caps(config_path: Path) -> Caps:
    """The batch caps *config_path*'s project runs with: the shipped ones under those the file sets.

    YamlSettingsSource merges the file as a mapping unchecked, so a file that
    holds something else is refused here, with a ValueError.
    """
    document = load_yaml_file(config_path) if config_path.exists() else {}
    if not isinstance(document, Mapping):
        raise ValueError(f'top level is a {type(document).__name__}, expected a mapping')
    layers = YamlSettingsSource(OrchestratorConfig, config_path)()
    return Caps.of(MergeEvidenceConfig.model_validate(layers.get('merge_evidence') or {}))


def main(argv: Sequence[str], now: datetime | None = None) -> int:
    args = build_parser().parse_args(argv)
    try:
        window = parse_window(args.window, now or datetime.now(UTC))
    except argparse.ArgumentTypeError as exc:
        return _fault(exc)
    root = mlt.resolve_project_roots([args.project_root] if args.project_root else None)[0]
    config_path = root / PROJECT_CONFIG_FILENAME
    try:
        caps = project_caps(config_path)
    except (OSError, yaml.YAMLError, ValueError) as exc:
        return _fault(f'project config read failed: {config_path}: {exc}')
    db = Path(args.db).resolve() if args.db else runs_db(root)
    try:
        with closing(_connect_ro(db)) as conn:
            rows = load_rows(conn, window, caps)
    except (sqlite3.Error, MalformedEventRow) as exc:
        return _fault(f'events db read failed: {db}: {exc}')
    print(render(rows, source=f'runs.db {db}'))
    return 0


if __name__ == '__main__':
    sys.exit(main(sys.argv[1:]))
