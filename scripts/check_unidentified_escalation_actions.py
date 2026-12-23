#!/usr/bin/env python3
"""List the escalation records an unidentified connection resolved, parked or promoted inside a window.

Usage::

    scripts/check_unidentified_escalation_actions.py --window-secs 86400 \\
        [--queue-dir DIR ...]

ξ's read-only predicate for
``plans/review-all-s2-typed-escalation-record-facts-prd.md`` ε / ξ. Since S2 ε,
the escalation server stamps ``resolved_via`` on every record that a resolve, a
park or a promote writes, and ``filed_via`` on the level-2 record a promote
mints. ``unidentified`` means a header-less HTTP connection did it, and that
connection was warned rather than refused. Before ο turns that warning into a
refusal, this check names every such record, so that each connection can be
given an ``X-Escalation-Identity`` header first.

A record is a finding when its ``resolved_via`` is ``unidentified``, or when it
is a promote's mint (level ``escalation.models.PROMOTED_LEVEL`` with members)
whose ``filed_via`` is ``unidentified``. Each finding line names which stamps
matched. Any other ``filed_via`` is not a finding: a filing is never refused.

What a green run does NOT cover, for ξ's and ο's authors to weigh:

- The annotation tools. ``stamp_triage``, ``amend_escalation``, ``declare_pin``
  and ``claim_policy_class`` are authority-bearing
  (``escalation/src/escalation/authority.py::AUTHORITY_BEARING``) but write no
  channel stamp. Their only evidence is the WARNING line
  ``escalation/src/escalation/policy_gate.py::with_identity_warning`` logs for
  each warned call.
- Restamped records. ``resolved_via`` is last-writer: an applied close of any
  channel (an in-process close clears it, an identified one replaces it) and
  an identified promote fold each overwrite an ``unidentified`` stamp. So an
  unidentified park, or an unidentified promote that FOLDED into an existing
  L2, leaves no record stamp once such a write follows it. Only a mint
  survives this, through ``filed_via``, which nothing later rewrites. The same
  WARNING line is the remaining evidence.

It scans the queue of every root in ``shared.project_layout.KNOWN_PROJECT_ROOTS_ENV``
(``shared.project_layout.escalation_queue_dir``), then each ``--queue-dir`` (a
reconciliation queue, say). A known root without a queue is reported ``absent``
and is not an error, but a run that scanned no queue at all exits 2 rather than
vouch for nothing. A record is in the window when its FILE's mtime falls
inside it. ``park`` writes none of the record's timestamps, so a field-based
window would miss an unidentified park on an older record. Every resolve, park
and promote is a file write, and a later rewrite (triage, a late capture) can
only over-include. An in-window record that cannot be read or parsed
(``escalation.scan.read_escalation_for_scan``'s ``unreadable`` and
``unparsable``, an unknown ``CallerChannel`` value among them) is listed under
its queue, because the check cannot say what it records.

Exit codes:

- 0: every queue scanned, every in-window record read, and none is a finding;
- 1: one or more findings, each listed under its queue (any unread record is
  listed too);
- 2: usage error (``--window-secs`` not positive, a ``--queue-dir`` that is not
  a directory), or no queue was scanned;
- 3: no finding, but one or more in-window records could not be read, so the
  scan is incomplete.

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
from escalation.models import PROMOTED_LEVEL, CallerChannel, Escalation
from escalation.scan import iter_all_escalation_paths, read_escalation_for_scan
from shared.project_layout import (
    KNOWN_PROJECT_ROOTS_ENV,
    escalation_queue_dir,
    known_project_roots,
)

_SCAN_CONTEXT = 'check_unidentified_escalation_actions'

EXIT_CLEAN = 0
EXIT_FINDINGS = 1
EXIT_NOTHING_SCANNED = 2
EXIT_INCOMPLETE = 3


@dataclass(frozen=True)
class Finding:
    """One record an unidentified connection resolved, parked or promoted.

    *stamps* names the channel fields that read ``unidentified``: ``resolved_via``,
    ``filed_via`` (a promote's mint) or both.
    """

    record_id: str
    level: int
    status: str
    resolution_action: str | None
    resolved_by: str | None
    stamps: tuple[str, ...]

    def line(self) -> str:
        return (
            f'  {self.record_id} level={self.level} status={self.status} '
            f'resolution_action={self.resolution_action} resolved_by={self.resolved_by} '
            f'stamps={",".join(self.stamps)}'
        )


@dataclass(frozen=True)
class Unread:
    """One in-window record file the check could not read or parse."""

    path: Path
    reason: str

    def line(self) -> str:
        return f'  not read ({self.reason}): {self.path}'


@dataclass(frozen=True)
class QueueScan:
    """What one queue's in-window records say: the findings, and the records not read."""

    findings: tuple[Finding, ...]
    unread: tuple[Unread, ...]


def unidentified_stamps(esc: Escalation) -> tuple[str, ...]:
    """The channel stamps on *esc* that make it a finding; empty when it is none."""
    stamps: list[str] = []
    if (
        esc.filed_via is CallerChannel.UNIDENTIFIED
        and esc.level == PROMOTED_LEVEL and esc.members
    ):
        stamps.append('filed_via')
    if esc.resolved_via is CallerChannel.UNIDENTIFIED:
        stamps.append('resolved_via')
    return tuple(stamps)


def parse_args(argv: Sequence[str] | None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description=(
            'List the escalation records an unidentified connection resolved, '
            'parked or promoted inside the window (S2 ε / ξ). The annotation tools '
            'leave no record stamp and are not covered. Read-only.'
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


def scan_queue(queue_dir: Path, *, since: float) -> QueueScan:
    """The findings and unread records among *queue_dir*'s files changed at or after *since*."""
    findings: list[Finding] = []
    unread: list[Unread] = []
    for path in iter_all_escalation_paths(queue_dir):
        try:
            mtime = path.stat().st_mtime
        except FileNotFoundError:
            continue
        if mtime < since:
            continue
        esc, reason = read_escalation_for_scan(path, context=_SCAN_CONTEXT)
        if esc is None:
            # 'vanished' is a concurrent archive or prune, not a gap in the scan.
            if reason != 'vanished':
                unread.append(Unread(path=path, reason=reason))
            continue
        stamps = unidentified_stamps(esc)
        if not stamps:
            continue
        findings.append(Finding(
            record_id=esc.id,
            level=esc.level,
            status=str(esc.status),
            resolution_action=esc.resolution_action,
            resolved_by=esc.resolved_by,
            stamps=stamps,
        ))
    return QueueScan(findings=tuple(findings), unread=tuple(unread))


def main(argv: Sequence[str] | None = None) -> int:
    args = parse_args(argv)
    since = time.time() - args.window_secs
    total = 0
    unread = 0
    scanned = 0
    for queue_dir, present in discover_queues(args.queue_dir):
        if not present:
            print(f'{queue_dir}: absent')
            continue
        scanned += 1
        scan = scan_queue(queue_dir, since=since)
        total += len(scan.findings)
        unread += len(scan.unread)
        header = f'{queue_dir}: {len(scan.findings)} unidentified resolve, park or promote record(s)'
        if scan.unread:
            header += f', {len(scan.unread)} record(s) not read'
        print(header)
        for finding in scan.findings:
            print(finding.line())
        for record in scan.unread:
            print(record.line())
    window = f'in the last {args.window_secs}s'
    if not scanned:
        print(
            f'no escalation queue was scanned: name a root with a queue in '
            f'{KNOWN_PROJECT_ROOTS_ENV}, or pass --queue-dir',
        )
        return EXIT_NOTHING_SCANNED
    not_read = f'; {unread} record(s) could not be read' if unread else ''
    if total:
        print(
            f'{total} unidentified resolve, park or promote record(s) {window} '
            f'across {scanned} queues{not_read}',
        )
        return EXIT_FINDINGS
    if unread:
        print(
            f'no unidentified resolve, park or promote found {window}, but the scan of '
            f'{scanned} queues is incomplete: {unread} record(s) could not be read',
        )
        return EXIT_INCOMPLETE
    print(f'no unidentified resolve, park or promote found in {scanned} queues {window}')
    return EXIT_CLEAN


if __name__ == '__main__':
    raise SystemExit(main())
