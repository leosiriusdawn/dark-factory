#!/usr/bin/env python3
"""Report whether resumed dispatches kept their session's system prompt (task 4944).

Answers one question: did each resumed dispatch (one ``invocations`` row, so
one attempt, not one invocation) send the same system-prompt bytes as its
session's first recorded dispatch? The comparison is
``shared/src/shared/sysprompt_swap.py::read_resume_checks`` over the
``sysprompt_sha`` stamps task 3986 added.

STRICTLY READ-ONLY: the store is opened ``mode=ro`` and nothing is written. It
asserts no threshold; it counts verdicts per role, lists every swap, and leaves
the judgement to a human.

COVERAGE: ``no_prior_dispatch`` counts resumes whose session origin has no
row. Two known sources: a workflow cap-hit resume inside one
``TaskWorkflow._invoke`` (that writer records only its final attempt), and a
crash-recovery resume whose killed process wrote no row.
"""

from __future__ import annotations

import argparse
import sys
from collections import Counter
from collections.abc import Iterable, Sequence
from datetime import UTC, datetime, timedelta
from pathlib import Path

import _checkout as _checkout
from shared.project_layout import default_project_root, runs_db
from shared.sysprompt_swap import (
    CharterVerdict,
    NoInvocationsTable,
    ResumeCheck,
    UnstampedStore,
    read_resume_checks,
)
from shared.tasks_db_readonly import SqliteStore, TaskDbUnreadable, connect_ro

EXIT_REPORT = 0
"""The report was printed, whatever it found."""
EXIT_UNSTAMPED_STORE = 3
"""The store predates task 3986's stamp columns, so nothing is verifiable."""
EXIT_UNREADABLE_STORE = 4
"""The store could not be opened as a runs.db, or holds no invocations table."""

DEFAULT_LOOKBACK = timedelta(days=7)
DIGEST_PREFIX = 12


def aware_datetime(value: str) -> datetime:
    """argparse type: an ISO-8601 timestamp that carries a UTC offset."""
    try:
        moment = datetime.fromisoformat(value)
    except ValueError as exc:
        raise argparse.ArgumentTypeError(f'not ISO-8601: {value!r}') from exc
    if moment.utcoffset() is None:
        raise argparse.ArgumentTypeError(
            f'{value!r} has no UTC offset; add one, e.g. +00:00'
        )
    return moment.astimezone(UTC)


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Report whether resumed dispatches kept their session's system prompt."
    )
    parser.add_argument(
        '--db',
        type=Path,
        default=None,
        help="runs.db to read (default: the main checkout's)",
    )
    parser.add_argument(
        '--since',
        type=aware_datetime,
        default=None,
        help='window start, inclusive, aware ISO-8601 (default: 7 days ago)',
    )
    parser.add_argument(
        '--until',
        type=aware_datetime,
        default=None,
        help='window end, exclusive, aware ISO-8601 (default: open)',
    )
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    # Resolved here, not in build_parser: an explicit --db, or --help, must
    # not need this script's tree to resolve to a main checkout.
    db = args.db if args.db is not None else runs_db(default_project_root())
    since = args.since or datetime.now(UTC) - DEFAULT_LOOKBACK
    try:
        conn = connect_ro(db, store=SqliteStore.RUNS)
    except TaskDbUnreadable as exc:
        print(exc, file=sys.stderr)
        return EXIT_UNREADABLE_STORE
    try:
        checks = read_resume_checks(conn, since=since, until=args.until)
    except NoInvocationsTable as exc:
        print(f'{db}: {exc}', file=sys.stderr)
        return EXIT_UNREADABLE_STORE
    except UnstampedStore as exc:
        print(f'{db}: {exc}', file=sys.stderr)
        return EXIT_UNSTAMPED_STORE
    finally:
        conn.close()
    print(render_report(checks, db=db, since=since, until=args.until))
    return EXIT_REPORT


def render_report(
    checks: Sequence[ResumeCheck],
    *,
    db: Path,
    since: datetime,
    until: datetime | None,
) -> str:
    lines = _header(db=db, since=since, until=until, total=len(checks))
    lines += _role_lines(checks)
    lines += _swapped_lines(c for c in checks if c.verdict is CharterVerdict.SWAPPED)
    return '\n'.join(lines)


def _header(
    *, db: Path, since: datetime, until: datetime | None, total: int
) -> list[str]:
    end = 'open' if until is None else until.astimezone(UTC).isoformat()
    return [
        f'store: {db}',
        f'window: completed_at in [{since.astimezone(UTC).isoformat()}, {end})',
        f'resumed dispatches (attempts, not invocations): {total}',
        '',
        'per role:',
    ]


def _role_lines(checks: Sequence[ResumeCheck]) -> list[str]:
    by_role: dict[str, Counter[CharterVerdict]] = {}
    for check in checks:
        by_role.setdefault(check.dispatch.role, Counter())[check.verdict] += 1
    if not by_role:
        return ['  none']
    return [_role_line(role, by_role[role]) for role in sorted(by_role)]


def _role_line(role: str, counts: Counter[CharterVerdict]) -> str:
    cells = ' '.join(f'{verdict}={counts[verdict]}' for verdict in CharterVerdict)
    verified = sum(n for verdict, n in counts.items() if verdict.verified)
    return f'  {role} {cells} verified={verified}/{counts.total()}'


def _swapped_lines(swapped: Iterable[ResumeCheck]) -> list[str]:
    lines = ['', 'SWAPPED:']
    for check in swapped:
        d = check.dispatch
        lines.append(
            f'  id={d.row_id} role={d.role} task={d.task_id} session={d.session_id} '
            f'completed_at={d.completed_at} '
            f'expected={_short(check.expected_sha)} sent={_short(d.sysprompt_sha)}'
        )
    if len(lines) == 2:
        lines.append('  none')
    return lines


def _short(digest: str | None) -> str:
    return 'none' if digest is None else digest[:DIGEST_PREFIX]


if __name__ == '__main__':
    sys.exit(main())
