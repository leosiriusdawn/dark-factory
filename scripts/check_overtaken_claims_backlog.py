#!/usr/bin/env python3
"""Has the overtaken-claims backlog drained, or the deadline passed? A predicate over the nightly report.

Leo's ruling on esc-overtaken-claims-backlog-3 (2026-12-31) raised
overtaken_claims.max_adjudications_per_run from 200 to 500 until the backlog
drains. The gate running this predicate releases the task that sets it back.
The report is the one fused-memory/scripts/overtaken_claims.py sweep writes
(OPERATIONS.md, "Nightly overtaken-claim adjudicator (02:45)").

    scripts/check_overtaken_claims_backlog.py --report PATH --below N --deadline ISO8601-WITH-OFFSET
        [--kind KIND ...] [--now ISO8601-WITH-OFFSET]

Exit status (docs/task-authoring.md section 6, scripts/_predicate_exit.py):
  0   the deadline has passed, or the report is a complete, non-dry run whose
      backlog for every --kind (default task_link and file_marker) is below N
  75  otherwise: the gate re-arms and asks again
  1   the check itself failed: a bad argument, or a report it cannot read
The last stdout line is one JSON object. Read-only.
"""
from __future__ import annotations

import json
import sys
from collections.abc import Sequence
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, Final

from _predicate_exit import EXIT_ERROR, EXIT_NOT_YET, PredicateParser

DEFAULT_KINDS: Final = ('task_link', 'file_marker')


class ReportUnreadable(Exception):
    """The report could not be read as a sweep report; the message says why."""


def _aware(text: str) -> datetime:
    moment = datetime.fromisoformat(text)
    if moment.tzinfo is None:
        raise ValueError(f'{text!r} has no UTC offset')
    return moment


def _parser() -> PredicateParser:
    parser = PredicateParser(prog='check_overtaken_claims_backlog.py')
    parser.add_argument('--report', type=Path, required=True)
    parser.add_argument('--below', type=int, required=True)
    parser.add_argument('--deadline', type=_aware, required=True)
    parser.add_argument('--kind', action='append', dest='kinds')
    parser.add_argument('--now', type=_aware, default=None)
    return parser


def _read_report(path: Path, kinds: Sequence[str]) -> dict[str, Any]:
    try:
        report = json.loads(path.read_text())
    except (OSError, ValueError) as exc:
        raise ReportUnreadable(f'{path}: {exc}') from exc
    backlog = report.get('backlog') if isinstance(report, dict) else None
    if not isinstance(backlog, dict) or not all(isinstance(backlog.get(kind), int) for kind in kinds):
        raise ReportUnreadable(f'{path}: no integer backlog for each of {list(kinds)}')
    return report


def verdict(report: dict[str, Any], kinds: Sequence[str], below: int) -> tuple[bool, str]:
    if report.get('dry_run') or report.get('complete') is not True:
        return False, 'the report is a dry or incomplete run'
    over = [kind for kind in kinds if report['backlog'][kind] >= below]
    if over:
        return False, f'backlog at or above {below} for {over}'
    return True, f'backlog below {below} for {list(kinds)}'


def main(argv: Sequence[str] | None = None) -> int:
    args = _parser().parse_args(argv)
    kinds = tuple(args.kinds or DEFAULT_KINDS)
    now = args.now or datetime.now(UTC)
    try:
        report = _read_report(args.report, kinds)
    except ReportUnreadable as exc:
        if now >= args.deadline:
            print(json.dumps({'due': True, 'reason': 'deadline passed', 'report_error': str(exc)}))
            return 0
        print(f'report unreadable: {exc}', file=sys.stderr)
        return EXIT_ERROR
    drained, reason = verdict(report, kinds, args.below)
    due = drained or now >= args.deadline
    if not drained and due:
        reason = f'deadline passed ({reason})'
    print(json.dumps({
        'due': due,
        'reason': reason,
        'backlog': {kind: report['backlog'][kind] for kind in kinds},
        'report_finished_at': report.get('finished_at'),
    }))
    return 0 if due else EXIT_NOT_YET


if __name__ == '__main__':
    sys.exit(main())
