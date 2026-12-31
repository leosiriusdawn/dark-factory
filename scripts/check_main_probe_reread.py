#!/usr/bin/env python3
"""Is the re-read of the skipped main probe due? A predicate over runs.db's main_probe rows.

Task 15697 lets the contagion guard answer some task-role reds from the merge
gate's pass at main's tip, without probing main. Leo's ruling (esc-12048-1)
has that decision read again after the first real inherited break since the
skip was deployed, or the first audit whose probe disagreed with a skip. Both
are a main_probe row whose verdict is inherited, in either role. What the
fields mean: OPERATIONS.md, "The contagion guard's main_probe events".

    scripts/check_main_probe_reread.py --runs-db PATH --since ISO8601-WITH-OFFSET

Exit status, and what it does to the gate (docs/task-authoring.md section 6):
  75  no such row yet: the gate re-arms and asks again
  3   there is one: the gate escalates, carrying this output
  1   the check itself failed: a bad argument, or a store or row it cannot read
Never 0: only a human closes this gate. On 75 and 3 the last stdout line is
one JSON object. Read-only.
"""
from __future__ import annotations

import argparse
import json
import sqlite3
import sys
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Any, Final

import _checkout as _checkout
from _predicate_exit import EXIT_ERROR, EXIT_NOT_YET, PredicateParser
from orchestrator.main_probe_record import AuditOutcome, ProbePath, ProbeReason, ProbeVerdict
from shared.run_events import EventType
from shared.runs_read.events import EventRow, MalformedEventRow, decode_event_row
from shared.runs_read.query import Absent, Read, RunsQuery, producer_timestamp, read_runs_db

EXIT_REREAD_DUE: Final = 3
_MAX_TRIGGERS: Final = 5
#: decode_event_row's columns, plus the role column it does not read.
_GUARD_ROWS_SQL: Final = (
    'SELECT id, timestamp, run_id, task_id, event_type, phase, data, duration_ms, role FROM events '
    'WHERE event_type = ? AND timestamp >= ? ORDER BY id'
)


class StoreUnreadable(Exception):
    """The runs.db could not be read; the message names it and says why."""


@dataclass(frozen=True)
class GuardRow:
    """One main_probe row: its event, who asked, and the two outcomes the re-read turns on."""

    event: EventRow
    role: str | None
    verdict: ProbeVerdict
    audit: AuditOutcome | None

    @classmethod
    def of(cls, row: sqlite3.Row) -> GuardRow:
        event = decode_event_row(row)
        audit = event.data.get('audit')
        try:
            return cls(
                event, row['role'], ProbeVerdict(event.data.get('verdict')),
                None if audit is None else AuditOutcome(audit),
            )
        except ValueError as exc:
            raise MalformedEventRow(f'events row {event.id}: {exc}') from exc

    @property
    def inherited(self) -> bool:
        return self.verdict is ProbeVerdict.INHERITED

    def as_trigger(self) -> dict[str, Any]:
        return {
            'event_id': self.event.id,
            'timestamp': self.event.timestamp.isoformat(),
            'task_id': self.event.task_id,
            'role': self.role,
            'path': self.event.data.get('path'),
            'reason': self.event.data.get('reason'),
            'audit': None if self.audit is None else self.audit.value,
            'main_sha': self.event.data.get('main_sha'),
        }


def _decode(rows: Sequence[sqlite3.Row]) -> list[GuardRow]:
    return [GuardRow.of(row) for row in rows]


def guard_rows(runs_db: Path, since: datetime) -> list[GuardRow]:
    """Every main_probe row of *runs_db* stamped at or after *since*, oldest first."""
    query = RunsQuery(
        _GUARD_ROWS_SQL, (EventType.main_probe.value, producer_timestamp(since)), decode=_decode,
    )
    try:
        result = read_runs_db(runs_db, query)
    except MalformedEventRow as exc:
        raise StoreUnreadable(f'{runs_db}: {exc}') from exc
    if isinstance(result, Read):
        return result.value
    raise StoreUnreadable(f'{runs_db}: {"no such file" if isinstance(result, Absent) else result.reason}')


def summary(rows: Sequence[GuardRow], since: datetime) -> dict[str, Any]:
    """The JSON verdict. A disagreeing audit is itself an inherited row, so *inherited* counts every trigger."""
    triggers = [row for row in rows if row.inherited]
    return {
        'verdict': 'reread_due' if triggers else 'not_yet',
        'since': since.isoformat(),
        'skipped': sum(row.event.data.get('reason') == ProbeReason.BASELINE_ATTRIBUTED for row in rows),
        'audited': {outcome.value: sum(row.audit is outcome for row in rows) for outcome in AuditOutcome},
        'inherited': len(triggers),
        'legacy_probes': sum(row.event.data.get('path') == ProbePath.LEGACY_PROBE for row in rows),
        'first_triggers': [row.as_trigger() for row in triggers[:_MAX_TRIGGERS]],
    }


def _instant(text: str) -> datetime:
    try:
        instant = datetime.fromisoformat(text)
    except ValueError as exc:
        raise argparse.ArgumentTypeError(f'{text!r} is not ISO-8601') from exc
    if instant.utcoffset() is None:
        raise argparse.ArgumentTypeError(f'{text!r} carries no UTC offset')
    return instant


def _parser() -> PredicateParser:
    parser = PredicateParser(
        prog='check_main_probe_reread', allow_abbrev=False,
        description='Is the re-read of the skipped main probe due?',
    )
    parser.add_argument('--runs-db', type=Path, required=True, metavar='PATH')
    parser.add_argument('--since', type=_instant, required=True, metavar='ISO8601-WITH-OFFSET')
    return parser


def main(argv: Sequence[str]) -> int:
    args = _parser().parse_args(argv)
    try:
        rows = guard_rows(args.runs_db, args.since)
    except StoreUnreadable as exc:
        print(f'check_main_probe_reread: {exc}', file=sys.stderr)
        return EXIT_ERROR
    found = summary(rows, args.since)
    print(
        f'{found["inherited"]} inherited main_probe row(s) since {found["since"]}, '
        f'beside {found["skipped"]} skipped probe(s) and {found["legacy_probes"]} legacy probe(s)'
    )
    print(json.dumps(found))
    return EXIT_REREAD_DUE if found['inherited'] else EXIT_NOT_YET


if __name__ == '__main__':
    sys.exit(main(sys.argv[1:]))
