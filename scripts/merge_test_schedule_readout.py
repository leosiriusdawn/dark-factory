#!/usr/bin/env python3
"""Readout of the rotating merge test schedule (plans/rotating-merge-test-schedule-prd.md §6.5), task 12430.

Usage:
    python3 scripts/merge_test_schedule_readout.py --live-check [--project-root ROOT] [--days N]
    uv run --project orchestrator python scripts/merge_test_schedule_readout.py
        [--project-root ROOT] [--config PATH] [--days N] [--json] [--turn-on-check]

--live-check runs under a bare python3 with no virtualenv: at module level this file imports only the
standard library and shared.project_layout, a stdlib-only module that ``import _checkout`` binds from this
checkout's own source. The readout and --turn-on-check import the orchestrator package, so they run under
``uv run --project orchestrator`` or the main checkout's ``.venv/bin/python``.

The window is [now - days, now), 14 days unless --days says otherwise. --project-root defaults to the main
checkout of the repository holding this script (shared.project_layout.main_checkout_of); --config defaults to
<root>/dark-factory-orchestrator.yaml. The readout refuses a config whose project_root (ORCH_PROJECT_ROOT
outranks the yaml's key) resolves to another root than --project-root, since section 14 plans the config's
modules against --project-root's git.

--live-check asks whether the record-only producers are live: (schedule_blocks) a merge_verify row in the
window carries a ``schedule`` block; (coverage_from_verdicts) a file_coverage row's run key is one of those
blocks' run keys; (remote_digest_matched) a remote runner's block reports ``digest_matched`` true. A
merge_verify row the readout could not decode (data not a JSON object, or a ``schedule`` that is not one) fails
the live check as ``unreadable_rows``, as it fails the readout.
--turn-on-check judges the PRD's turn-on marks. For both, the last line of stdout is compact JSON of at most
400 characters. A section with no measurement prints ``no producer has written here``.

EXIT CODES: 0 the readout printed, the live check found every condition, or every turn-on mark is met;
1 a condition or a mark failed, a store could not be read, or the config could not be loaded; 2 a usage error.

STRICTLY READ-ONLY: every database is opened through a ``mode=ro`` URI and only when it already exists; git
is only read. SQLite may leave the -wal/-shm sidecars of a WAL database it read.
"""
from __future__ import annotations

import argparse
import json
import sqlite3
import sys
from collections.abc import Sequence
from contextlib import closing
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import _checkout as _checkout
from shared.project_layout import (
    CheckoutRootError,
    main_checkout_of,
    orchestrator_data_dir,
    runs_db,
)

DEFAULT_DAYS = 14
NOTE_CAP = 400
EXIT_OK = 0
EXIT_FAILED = 1

SCHEDULE_BLOCKS = 'schedule_blocks'
COVERAGE_FROM_VERDICTS = 'coverage_from_verdicts'
REMOTE_DIGEST_MATCHED = 'remote_digest_matched'
LIVE_CONDITIONS = (SCHEDULE_BLOCKS, COVERAGE_FROM_VERDICTS, REMOTE_DIGEST_MATCHED)
#: The count of window merge_verify rows the readout would refuse to read; any fails the live check.
UNREADABLE_ROWS = 'unreadable_rows'
#: The schedule store's file under the data dir; the package's own spelling is state.py::schedule_db_path,
#: which a bare python3 cannot import (the live-check tests pin that the two agree).
SCHEDULE_DB_NAME = 'merge_test_schedule.db'

NO_PRODUCER = 'no producer has written here'


def _days(text: str) -> int:
    try:
        days = int(text)
    except ValueError:
        raise argparse.ArgumentTypeError(f'--days takes a whole number, got {text!r}') from None
    if days < 1:
        raise argparse.ArgumentTypeError(f'--days must be at least 1, got {days}')
    return days


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog='merge_test_schedule_readout.py', description='Read-only readout of the rotating merge test schedule.',
    )
    parser.add_argument('--project-root', type=Path, default=None, help='Project root (default: the main checkout).')
    parser.add_argument('--config', type=Path, default=None, help='Orchestrator config (default: <root>/dark-factory-orchestrator.yaml).')
    parser.add_argument('--days', type=_days, default=DEFAULT_DAYS, help=f'Window length in days (default {DEFAULT_DAYS}).')
    parser.add_argument('--json', action='store_true', help='Print one JSON document of every section instead of text.')
    modes = parser.add_mutually_exclusive_group()
    modes.add_argument('--live-check', action='store_true', help='Stdlib only: are the record-only producers live?')
    modes.add_argument('--turn-on-check', action='store_true', help='Judge the turn-on marks.')
    return parser


def _connect_ro(path: Path) -> sqlite3.Connection:
    """Open *path* read-only: a write fails loudly and a wrong path raises instead of creating a db."""
    return sqlite3.connect(f'file:{path.resolve()}?mode=ro', uri=True)


def compact_line(payload: dict[str, Any], list_key: str) -> str:
    """*payload* as compact JSON of at most NOTE_CAP characters, never shortening its verdict.

    *list_key*'s list loses items from its end first, counted under ``<list_key>_truncated``; then a long
    ``error`` text is cut; a payload still too long keeps only its verdict.
    """
    shown = dict(payload)
    items = list(shown.get(list_key) or [])
    for keep in range(len(items), -1, -1):
        shown[list_key] = items[:keep]
        if keep < len(items):
            shown[f'{list_key}_truncated'] = len(items) - keep
        line = json.dumps(shown, separators=(',', ':'))
        if len(line) <= NOTE_CAP:
            return line
    error = shown.get('error')
    if isinstance(error, str):
        excess = len(json.dumps(shown, separators=(',', ':'))) - NOTE_CAP
        shown['error'] = error[: max(0, len(error) - excess - 3)] + '...'
        line = json.dumps(shown, separators=(',', ':'))
        if len(line) <= NOTE_CAP:
            return line
    return json.dumps({'verdict': payload.get('verdict'), 'truncated': True}, separators=(',', ':'))


# ---------------------------------------------------------------------------
# --live-check: standard library only
# ---------------------------------------------------------------------------


def _live_blocks(runs: Path, start: datetime, end: datetime) -> tuple[list[dict[str, Any]], int]:
    """The ``schedule`` blocks of the window's merge_verify rows, and the count of rows the readout would refuse:
    data that is not a JSON object, or a ``schedule`` that is not one. A row with no ``schedule`` is neither."""
    if not runs.exists():
        return [], 0
    with closing(_connect_ro(runs)) as conn:
        rows = conn.execute(
            "SELECT data FROM events WHERE event_type = 'merge_verify' AND timestamp >= ? AND timestamp < ?",
            (start.isoformat(), end.isoformat()),
        ).fetchall()
    blocks = []
    unreadable = 0
    for (data,) in rows:
        try:
            parsed = json.loads(data) if data else {}
        except ValueError:
            parsed = None
        if not isinstance(parsed, dict):
            unreadable += 1
            continue
        if 'schedule' not in parsed:
            continue
        block = parsed['schedule']
        if isinstance(block, dict):
            blocks.append(block)
        else:
            unreadable += 1
    return blocks, unreadable


def _live_coverage(store: Path, run_keys: Sequence[str]) -> int:
    if not store.exists() or not run_keys:
        return 0
    with closing(_connect_ro(store)) as conn:
        row = conn.execute(
            'SELECT COUNT(*) FROM file_coverage WHERE run_key IN (SELECT value FROM json_each(?))',
            (json.dumps(sorted(set(run_keys))),),
        ).fetchone()
    return int(row[0])


def _digest_matched(block: dict[str, Any]) -> bool:
    report = block.get('remote_report')
    return isinstance(report, dict) and report.get('digest_matched') is True


def live_check(root: Path, start: datetime, end: datetime) -> int:
    try:
        blocks, unreadable = _live_blocks(runs_db(root), start, end)
        run_keys = [block['run_key'] for block in blocks if isinstance(block.get('run_key'), str)]
        counts = {
            SCHEDULE_BLOCKS: len(blocks),
            COVERAGE_FROM_VERDICTS: _live_coverage(orchestrator_data_dir(root) / SCHEDULE_DB_NAME, run_keys),
            REMOTE_DIGEST_MATCHED: sum(1 for block in blocks if _digest_matched(block)),
            UNREADABLE_ROWS: unreadable,
        }
    except sqlite3.Error as exc:
        print(f'live check: a store could not be read: {exc}')
        print(compact_line({'verdict': 'fail', 'failed': [], 'counts': {}, 'error': f'sqlite: {exc}'}, 'failed'))
        return EXIT_FAILED
    print(f'merge test schedule live check, window [{start.isoformat()}, {end.isoformat()})')
    failed = [key for key in LIVE_CONDITIONS if counts[key] == 0]
    for key in LIVE_CONDITIONS:
        print(f'  {key}: {"missing" if key in failed else "held"} ({counts[key]})')
    print(f'  {UNREADABLE_ROWS}: {unreadable} merge_verify rows the readout could not decode')
    if unreadable:
        failed.append(UNREADABLE_ROWS)
    print(compact_line({'verdict': 'fail' if failed else 'pass', 'failed': failed, 'counts': counts}, 'failed'))
    return EXIT_FAILED if failed else EXIT_OK


# ---------------------------------------------------------------------------
# The readout and --turn-on-check: these import the orchestrator package
# ---------------------------------------------------------------------------


def render_text(sections: Sequence[Any]) -> str:
    """Each section's title, its rule, then its lines, or the no-producer phrase when it measured nothing."""
    out: list[str] = []
    for section in sections:
        out.append(f'== {section.title} ==')
        out.append(f'rule: {section.rule}')
        out.extend(f'  {line}' for line in (section.lines if section.lines is not None else (NO_PRODUCER,)))
        out.append('')
    return '\n'.join(out)


def render_json(sections: Sequence[Any]) -> str:
    """One JSON document of every section's value, null where no producer has written."""
    return json.dumps({section.key: section.value for section in sections}, indent=2, sort_keys=True)


def _load(args: argparse.Namespace, now: datetime) -> tuple[Any, Any, Any]:
    """The orchestrator config, the readout_sources module and the window, for both modes that import the
    orchestrator package, which a bare python3 lacks. A config that does not load raises _ConfigUnloadable."""
    from orchestrator.config import load_config
    from orchestrator.merge_test_schedule import readout_sources

    try:
        config = load_config(args.config)
    except Exception as exc:  # the config's own error types vary (missing file, yaml, validation)
        raise _ConfigUnloadable(f'the config {args.config} could not be loaded: {exc}') from exc
    return config, readout_sources, readout_sources.ReadWindow(now - timedelta(days=args.days), now)


class _ConfigUnloadable(Exception):
    """The orchestrator config could not be loaded."""


def _readout(args: argparse.Namespace, now: datetime) -> int:
    """The readout's sections, as text or --json."""
    from orchestrator.merge_test_schedule import readout

    try:
        config, sources, window = _load(args, now)
    except _ConfigUnloadable as exc:
        print(f'merge_test_schedule_readout: {exc}', file=sys.stderr)
        return EXIT_FAILED
    try:
        evidence = sources.read_readout_evidence(args.project_root, config, window)
    except sources.ReadoutReadError as exc:
        print(f'merge_test_schedule_readout: {exc}', file=sys.stderr)
        return EXIT_FAILED
    sections = readout.readout_sections(evidence)
    print(render_json(sections) if args.json else render_text(sections))
    return EXIT_OK


def _turn_on_failure(why: str) -> int:
    print(f'merge_test_schedule_readout: {why}', file=sys.stderr)
    print(compact_line({'verdict': 'fail', 'marks': {}, 'failed': [], 'error': why}, 'failed'))
    return EXIT_FAILED


def _mark_line(mark: Any, outcome: Any) -> str:
    """One mark's line; a no-producer mark is not met, and says why."""
    if mark.verdict is outcome.MET:
        shown = 'met'
    elif mark.verdict is outcome.NO_PRODUCER:
        shown = f'not met ({NO_PRODUCER})'
    else:
        shown = 'not met'
    return f'mark {mark.key}: measured {mark.measured or NO_PRODUCER}; threshold {mark.threshold}; verdict: {shown}'


def _turn_on_check(args: argparse.Namespace, now: datetime) -> int:
    """The turn-on marks, judged on the marks' evidence alone (no git work); exit 0 iff every mark is met.

    Any failure, a config that does not load or a fault of any read, still ends with the JSON verdict line.
    """
    from orchestrator.merge_test_schedule import readout

    try:
        config, sources, window = _load(args, now)
        evidence = sources.read_mark_evidence(args.project_root, config.merge_test_schedule, window)
    except _ConfigUnloadable as exc:
        return _turn_on_failure(str(exc))
    except Exception as exc:  # ReadoutReadError, or any fault of a read (an OSError on a store, say)
        return _turn_on_failure(f'{type(exc).__name__}: {exc}')
    verdicts = readout.mark_verdicts(evidence)
    print(f'merge test schedule turn-on check, window {window.text()}')
    for mark in verdicts:
        print(_mark_line(mark, readout.MarkOutcome))
        if mark.minimum is not None:
            print(f'landing minimum: {mark.minimum} landings (stop.window_landings): {mark.reason}')
    failed = [mark.key for mark in verdicts if not mark.met]
    print(compact_line({
        'verdict': 'fail' if failed else 'pass', 'marks': {mark.key: mark.verdict.value for mark in verdicts},
        'failed': failed,
    }, 'failed'))
    return EXIT_FAILED if failed else EXIT_OK


def main(argv: Sequence[str] | None = None, now: datetime | None = None) -> int:
    args = build_parser().parse_args(argv)
    moment = datetime.now(UTC) if now is None else now
    if args.project_root is None:
        try:
            args.project_root = main_checkout_of(Path(__file__))
        except CheckoutRootError as exc:
            print(f'merge_test_schedule_readout: {exc}', file=sys.stderr)
            if args.live_check or args.turn_on_check:
                print(compact_line({'verdict': 'fail', 'failed': [], 'error': str(exc)}, 'failed'))
            return EXIT_FAILED
    if args.config is None:
        args.config = args.project_root / 'dark-factory-orchestrator.yaml'
    start = moment - timedelta(days=args.days)
    if args.live_check:
        return live_check(args.project_root, start, moment)
    if args.turn_on_check:
        return _turn_on_check(args, moment)
    return _readout(args, moment)


if __name__ == '__main__':
    sys.exit(main())
