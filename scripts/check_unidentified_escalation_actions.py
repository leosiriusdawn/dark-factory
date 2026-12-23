#!/usr/bin/env python3
"""List the unidentified authority-bearing escalation actions taken inside a window.

Usage::

    scripts/check_unidentified_escalation_actions.py --window-secs 86400 \\
        [--queue-dir DIR ...]

ξ's read-only predicate for
``plans/review-all-s2-typed-escalation-record-facts-prd.md`` ε / ξ. Since S2 ε,
the escalation server stamps ``resolved_via`` on every record that a resolve, a
park or a promote writes. ``unidentified`` means a header-less HTTP connection
did it, and that connection was warned rather than refused. Before ο turns
that warning into a refusal, this check names every such record, so that each
connection can be given an ``X-Escalation-Identity`` header first.

It scans the queue of every root in ``shared.project_layout.KNOWN_PROJECT_ROOTS_ENV``
(``shared.project_layout.escalation_queue_dir``), then each ``--queue-dir`` (a
reconciliation queue, say). A known root without a queue is reported ``absent``
and is not an error. A record is in the window when its FILE's mtime falls
inside it. ``park`` writes none of the record's timestamps, so a field-based
window would miss an unidentified park on an older record. Every resolve, park
and promote is a file write, and a later rewrite (triage, a late capture) can
only over-include.

Exit codes:

- 0: no unidentified authority-bearing action in any queue;
- 1: one or more, each listed under its queue;
- 2: usage error (``--window-secs`` not positive, a ``--queue-dir`` that is not
  a directory).

Read-only: it writes nothing anywhere.
"""

from __future__ import annotations

import argparse
import os
import time
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path

import _checkout as _checkout
from escalation.models import CallerChannel
from escalation.scan import iter_all_escalation_paths, read_escalation_for_scan
from shared.project_layout import escalation_queue_dir, known_project_roots

_SCAN_CONTEXT = 'check_unidentified_escalation_actions'


@dataclass(frozen=True)
class Finding:
    """One record an unidentified connection resolved, parked or promoted."""

    record_id: str
    level: int
    status: str
    resolution_action: str | None
    resolved_by: str | None

    def line(self) -> str:
        return (
            f'  {self.record_id} level={self.level} status={self.status} '
            f'resolution_action={self.resolution_action} resolved_by={self.resolved_by}'
        )


def parse_args(argv: Sequence[str] | None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description=(
            'List the escalation records an unidentified connection resolved, '
            'parked or promoted inside the window (S2 ε / ξ). Read-only.'
        ),
    )
    parser.add_argument(
        '--window-secs', type=int, required=True,
        help='how far back to look, in seconds, by each record file\'s mtime',
    )
    parser.add_argument(
        '--queue-dir', action='append', default=[], type=Path,
        help='an extra escalation queue directory to scan (repeatable)',
    )
    args = parser.parse_args(argv)
    if args.window_secs <= 0:
        parser.error(f'--window-secs must be positive, got {args.window_secs}')
    for queue_dir in args.queue_dir:
        if not queue_dir.is_dir():
            parser.error(f'--queue-dir {queue_dir} is not a directory')
    return args


def discover_queues(
    explicit: Sequence[Path], environ: Mapping[str, str] = os.environ,
) -> list[tuple[Path, bool]]:
    """Every queue to scan, each with whether it is present, deduplicated by resolved path."""
    candidates = [escalation_queue_dir(root) for root in known_project_roots(environ)]
    candidates.extend(explicit)
    seen: set[Path] = set()
    queues: list[tuple[Path, bool]] = []
    for queue_dir in candidates:
        key = queue_dir.resolve()
        if key in seen:
            continue
        seen.add(key)
        queues.append((queue_dir, queue_dir.is_dir()))
    return queues


def unidentified_actions(queue_dir: Path, *, since: float) -> list[Finding]:
    """The records in *queue_dir* stamped ``resolved_via=unidentified`` whose file changed at or after *since*."""
    findings: list[Finding] = []
    for path in iter_all_escalation_paths(queue_dir):
        try:
            mtime = path.stat().st_mtime
        except FileNotFoundError:
            continue
        if mtime < since:
            continue
        esc, _reason = read_escalation_for_scan(path, context=_SCAN_CONTEXT)
        if esc is None or esc.resolved_via is not CallerChannel.UNIDENTIFIED:
            continue
        findings.append(Finding(
            record_id=esc.id,
            level=esc.level,
            status=str(esc.status),
            resolution_action=esc.resolution_action,
            resolved_by=esc.resolved_by,
        ))
    return findings


def main(argv: Sequence[str] | None = None) -> int:
    args = parse_args(argv)
    since = time.time() - args.window_secs
    total = 0
    scanned = 0
    for queue_dir, present in discover_queues(args.queue_dir):
        if not present:
            print(f'{queue_dir}: absent')
            continue
        scanned += 1
        findings = unidentified_actions(queue_dir, since=since)
        total += len(findings)
        print(f'{queue_dir}: {len(findings)} unidentified authority-bearing action(s)')
        for finding in findings:
            print(finding.line())
    if total:
        print(
            f'{total} unidentified authority-bearing action(s) in the last '
            f'{args.window_secs}s across {scanned} queues',
        )
        return 1
    print(
        f'no unidentified authority-bearing action found in {scanned} queues '
        f'in the last {args.window_secs}s',
    )
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
