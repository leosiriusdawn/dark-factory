#!/usr/bin/env python3
"""Audit a runs.db's merge-chain round records: the β audit of plans/merge-chain-visibility-prd.md §10.

Meant to run weekly on df after β deploys:

    .venv/bin/python scripts/check_chain_round_records.py --runs-db data/orchestrator/runs.db \\
        --since 2026-12-20T00:00:00+00:00

It reads the round records, the merge verifies and the merge finalizations
through EventStore, and reports shared/src/shared/merge_chain.py::audit_round_records:
rounds started and settled, rejected records, undecodable rows, each violation,
and the refusal or note. Exit 0 when the audit is clean, 1 when it found a
violation or refused, 2 when the runs.db does not exist (it is never created).
Undecodable rows are reported but do not change the exit code, so read that line too.
"""

from __future__ import annotations

import argparse
import sys
from collections.abc import Sequence
from datetime import UTC, datetime
from pathlib import Path

import _checkout as _checkout
from orchestrator.event_store import EventStore, EventType
from shared.merge_chain import ChainAudit, audit_round_records

_EPOCH = datetime.fromtimestamp(0, UTC)


def _instant(spec: str) -> datetime:
    try:
        parsed = datetime.fromisoformat(spec)
    except ValueError:
        raise argparse.ArgumentTypeError(f'bad ISO-8601 instant {spec!r}') from None
    return parsed if parsed.tzinfo is not None else parsed.replace(tzinfo=UTC)


def _audit(runs_db: Path, since: datetime) -> ChainAudit:
    store = EventStore(runs_db, run_id='check-chain-round-records')

    def rows(event_type: EventType) -> list[dict]:
        return store.fetch_events_since(event_type, since, fire_safe=False)

    return audit_round_records(
        started=rows(EventType.merge_chain_round_started),
        settled=rows(EventType.merge_chain_round_settled),
        rejected=rows(EventType.merge_chain_record_rejected),
        merge_verify=rows(EventType.merge_verify),
        merge_finalized=rows(EventType.merge_finalized),
    )


def _report(audit: ChainAudit) -> list[str]:
    lines = [
        f'rounds started: {audit.started}',
        f'rounds settled: {audit.settled}',
        f'rejected records: {audit.rejected}',
        f'undecodable rows: {audit.undecodable}',
    ]
    if not audit.violations:
        lines.append('violations: none')
    for violation in audit.violations:
        where = f'chain {violation.chain_id}' if violation.chain_id is not None else f'row {violation.row_id}'
        lines.append(f'violation: {violation.kind.value} ({where})')
    lines.extend(text for text in (audit.refusal, audit.note) if text is not None)
    return lines


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description='Audit a runs.db\'s merge-chain round records.')
    parser.add_argument('--runs-db', required=True, type=Path, help='the orchestrator runs.db to audit')
    parser.add_argument(
        '--since', type=_instant, default=_EPOCH, help='ISO-8601 instant; rows before it are left out'
    )
    args = parser.parse_args(argv)
    runs_db: Path = args.runs_db
    if not runs_db.is_file():
        print(f'no runs.db at {runs_db}', file=sys.stderr)
        return 2
    audit = _audit(runs_db, args.since)
    print('\n'.join(_report(audit)))
    return 0 if audit.ok else 1


if __name__ == '__main__':
    sys.exit(main())
