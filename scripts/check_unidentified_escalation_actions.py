#!/usr/bin/env python3
"""List the authority-bearing escalation acts an unidentified connection made inside a window.

Usage::

    scripts/check_unidentified_escalation_actions.py --window-secs 86400 \\
        [--queue-dir DIR ...]

ξ's read-only predicate for
``plans/review-all-s2-typed-escalation-record-facts-prd.md`` ε / ξ. A header-less
HTTP connection's authority-bearing call
(``escalation/src/escalation/authority.py::AUTHORITY_BEARING``) succeeds with a
warning until ο refuses it. Before ο lands, this check names every such act, so
that each connection can be given an ``X-Escalation-Identity`` header first.

It counts ``Escalation.unidentified_acts`` (task 15754): one entry per successful
call, no-op repeats included, appended by
``escalation/src/escalation/policy_gate.py::note_unidentified_act`` and never
rewritten. Each entry is one finding line: its time, tool, action, the record's
level when the call was made, and the record's id.

An act is in the window by its own ``at``, whatever was written to its record
since. A record file untouched since the window opened is skipped unread: an
in-window act would have rewritten it.

What a green run presumes:

- Every server writing these queues ran code that records acts for the whole
  window. An older server leaves none, so restart the fleet before the window
  opens.
- A refused call leaves no act, and a header-less ``claim_policy_class`` or
  ``release_policy_class`` is always refused.
- An act the server applied but could not record is not here. That call's answer
  carries ``identity_act_unrecorded``, and the server logged one ERROR line.

It scans the queue of every root in ``shared.project_layout.KNOWN_PROJECT_ROOTS_ENV``
(``shared.project_layout.escalation_queue_dir``), then each ``--queue-dir`` (a
reconciliation queue, say). A known root without a queue is reported ``absent``
and is not an error, but a run that scanned no queue at all exits 2 rather than
vouch for nothing. A record file changed inside the window that cannot be read or
parsed (``escalation.scan.read_escalation_for_scan``'s ``unreadable`` and
``unparsable``, a malformed act among them) is listed under its queue, because
the check cannot say what it records.

Exit codes:

- 0: every queue scanned, every record changed in the window read, and no act
  is a finding;
- 1: one or more findings, each listed under its queue (any unread record is
  listed too);
- 2: usage error (``--window-secs`` not positive, a ``--queue-dir`` that is not
  a directory), or no queue was scanned;
- 3: no finding, but one or more records changed in the window could not be
  read, so the scan is incomplete.

Read-only: it writes nothing anywhere.
"""

from __future__ import annotations

import argparse
import os
import time
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path

import _checkout as _checkout
from escalation.models import UnidentifiedAct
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
    """One authority-bearing act an unidentified connection made on one record."""

    record_id: str
    act: UnidentifiedAct

    def line(self) -> str:
        return (
            f'  {self.act["at"]} {self.act["tool"]} action={self.act["action"]} '
            f'level={self.act["level"]} record={self.record_id}'
        )


@dataclass(frozen=True)
class Unread:
    """One record file changed in the window that the check could not read or parse."""

    path: Path
    reason: str

    def line(self) -> str:
        return f'  not read ({self.reason}): {self.path}'


@dataclass(frozen=True)
class QueueScan:
    """What one queue's records changed in the window say: the findings, and the records not read."""

    findings: tuple[Finding, ...]
    unread: tuple[Unread, ...]


def parse_args(argv: Sequence[str] | None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description=(
            'List the unidentified authority-bearing act(s) recorded on the escalation '
            'records of each queue, windowed by each act\'s own time (S2 ε / ξ). Read-only.'
        ),
    )
    parser.add_argument(
        '--window-secs', type=int, required=True,
        help='how far back to look, in seconds, by each act\'s own time',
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
    """The acts at or after *since* in *queue_dir*, and the records changed since then but not read.

    The file mtime is only a prefilter: an act at or after *since* was written
    then, so a file older than that cannot hold one.
    """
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
        findings.extend(
            Finding(record_id=esc.id, act=act) for act in esc.unidentified_acts
            if datetime.fromisoformat(act['at']).timestamp() >= since
        )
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
        header = f'{queue_dir}: {len(scan.findings)} unidentified authority-bearing act(s)'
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
            f'{total} unidentified authority-bearing act(s) {window} '
            f'across {scanned} queues{not_read}',
        )
        return EXIT_FINDINGS
    if unread:
        print(
            f'no unidentified authority-bearing act found {window}, but the scan of '
            f'{scanned} queues is incomplete: {unread} record(s) could not be read',
        )
        return EXIT_INCOMPLETE
    print(f'no unidentified authority-bearing act found in {scanned} queues {window}')
    return EXIT_CLEAN


if __name__ == '__main__':
    raise SystemExit(main())
