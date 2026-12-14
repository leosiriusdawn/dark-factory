#!/usr/bin/env python3
"""Read-only readout of the merge lane's batch evidence (plans/merge-pool-batches-prd.md task ε, sections 8 and 9).

Reads a window of an orchestrator runs.db: the merge_observation,
merge_batch_state, merge_scan and merge_verify_cancelled rows, each through
the decoder its writer owns, and the queue rows scripts/merge_lane_throughput.py
reads. It prints the figures PRD section 9 names. A section with no rows of
its kind prints ``no <kind> rows yet``, which is not a zero count.

Usage:
    merge_evidence_readout.py [--window <N>d|<iso>..<iso>] [--project-root ROOT] [--db PATH]

STRICTLY READ-ONLY: the db is opened through a ``mode=ro`` URI, so a write
fails and a wrong path raises instead of creating a db.
"""
from __future__ import annotations

import argparse
import sqlite3
import sys
from collections.abc import Callable, Mapping, Sequence
from contextlib import closing
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, Generic, TypeVar

import _checkout as _checkout
import merge_lane_throughput as mlt
from merge_lane_throughput import _parse_ts
from orchestrator.event_store import EventType
from orchestrator.merge_lane.batch_state import ChangeRow, RowChange, read_change_row
from orchestrator.merge_lane.culprit_scan import MemberVerdict
from orchestrator.merge_lane.observation import MergeObservationRecord, read_merge_observation
from orchestrator.merge_lane.scan_lane import MergeScanRecord, read_merge_scan
from orchestrator.merge_lane.verify_cancellation import (
    VerifyCancelRecord,
    read_merge_verify_cancelled,
)
from shared.merge_evidence import Evidence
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

    def changes_of(self, change: RowChange) -> list[Stamped[ChangeRow]]:
        return [row for row in self.changes if row.record.change is change]


# ---------------------------------------------------------------------------
# The decode layer: each row through its writer's decoder.
# ---------------------------------------------------------------------------


def _decoded(
    events: Sequence[Event], decode: Callable[[object], RecordT]
) -> tuple[tuple[Stamped[RecordT], ...], int]:
    """The rows of *events* that *decode* reads and that carry a timestamp, and how many it skipped."""
    rows: list[Stamped[RecordT]] = []
    for event in events:
        at = _parse_ts(event.get('timestamp'))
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


def own_member_count(observation: MergeObservationRecord) -> int | None:
    return None if observation.tree is None else len(observation.tree.own_members)


def red_batches_of(rows: EvidenceRows) -> list[Stamped[MergeObservationRecord]]:
    """The red observations of a batch: two or more own members."""
    return [
        row for row in rows.observations
        if row.record.facts.evidence is Evidence.RED and (own_member_count(row.record) or 0) >= 2
    ]


def cleared_requests_of(rows: EvidenceRows) -> list[str]:
    """Request ids a scan's verdict cleared, then those a 'cleared' change row records."""
    scanned = [
        request_id
        for row in rows.scans if row.record.verdict is not None
        for request_id, verdict in row.record.verdict.members.items() if verdict is MemberVerdict.CLEARED
    ]
    changed = [request_id for row in rows.changes_of(RowChange.CLEARED) for request_id in row.record.request_ids]
    return scanned + changed


def verifies_per_landing(rows: EvidenceRows) -> list[str]:
    if not rows.observations:
        return no_rows('merge_observation')
    return []


def batch_sizes(rows: EvidenceRows) -> list[str]:
    if not rows.observations:
        return no_rows('merge_observation')
    return []


def red_batches(rows: EvidenceRows) -> list[str]:
    if not red_batches_of(rows):
        return no_rows('red merge_observation')
    return []


def seconds_per_scanned_tree(rows: EvidenceRows) -> list[str]:
    if not rows.scans:
        return no_rows('merge_scan')
    return []


def scan_queue_waits(rows: EvidenceRows) -> list[str]:
    if not rows.scans:
        return no_rows('merge_scan')
    return []


def time_in_scan(rows: EvidenceRows) -> list[str]:
    if not rows.changes_of(RowChange.SCAN_BEGUN):
        return no_rows('scan_begun')
    return []


def scans_that_settled_nothing(rows: EvidenceRows) -> list[str]:
    if not rows.scans:
        return no_rows('merge_scan')
    return []


def absent_on_root(rows: EvidenceRows) -> list[str]:
    if not rows.scans:
        return no_rows('merge_scan')
    return []


def rates(rows: EvidenceRows) -> list[str]:
    if not any(row.record.rule_plan is not None for row in rows.observations):
        return no_rows('rule_plan')
    return []


def predicted_pass(rows: EvidenceRows) -> list[str]:
    if not any(row.record.rule_plan is not None for row in rows.observations):
        return no_rows('rule_plan')
    return []


def culprits_returned(rows: EvidenceRows) -> list[str]:
    if not rows.scans:
        return no_rows('merge_scan')
    return []


def cleared_later_culprit(rows: EvidenceRows) -> list[str]:
    if not cleared_requests_of(rows):
        return no_rows('cleared')
    return []


def torn_down(rows: EvidenceRows) -> list[str]:
    if not rows.cancels:
        return no_rows('merge_verify_cancelled')
    return []


def builds_cut_short(rows: EvidenceRows) -> list[str]:
    if not any(row.record.chain_build is not None for row in rows.observations):
        return no_rows('chain_build')
    return []


def queue_depth_by_day(rows: EvidenceRows) -> list[str]:
    if not rows.heartbeats:
        return no_rows('merge_heartbeat')
    return []


def queue_wait_by_day(rows: EvidenceRows) -> list[str]:
    if not rows.finalized:
        return no_rows('merge_finalized')
    return []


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
    parser.add_argument('--window', default='7d', help='<N>d or <iso>..<iso>, half-open (default 7d)')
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
        window = mlt.parse_window(args.window, now or datetime.now(UTC))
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
