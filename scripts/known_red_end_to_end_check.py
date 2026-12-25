#!/usr/bin/env python3
"""Has a real red main been handled end to end: armed in the known-red book and cleared by a passing landing?

The predicate task 12445 polls (every 6 hours, per the 2026-12-06 amendment to
plans/rotating-merge-test-schedule-prd.md; built by task 12435). It reads runs.db read-only and
looks for one ``main_known_red`` event whose data says ``transition`` ``cleared`` and ``reason``
``PASSED_AT_LANDING`` (the keys ``orchestrator/src/orchestrator/merge_lane/known_red.py::
known_red_event_data`` fixes).

Exit 0 when such an event exists; EXIT_NOT_YET (75) when the store is readable and holds none yet;
EXIT_ERROR (1) for an absent or unreadable store, a store with no events table, or a bad argument.
The last stdout line is a compact JSON verdict under 400 characters. Stdlib only, apart from
shared.project_layout (itself stdlib only), the home of the runs.db path.
"""
from __future__ import annotations

import json
import sqlite3
import sys
from pathlib import Path
from urllib.parse import quote

import _checkout as _checkout
from _predicate_exit import EXIT_ERROR, EXIT_NOT_YET, PredicateParser
from shared.project_layout import runs_db

CHECK = 'known_red_end_to_end'
MISSING = 'no main_known_red cleared event with reason PASSED_AT_LANDING'
LINE_LIMIT = 400

_QUERY = """
SELECT COUNT(*), MAX(timestamp) FROM events
WHERE event_type = 'main_known_red'
  AND json_extract(data, '$.transition') = 'cleared'
  AND json_extract(data, '$.reason') = 'PASSED_AT_LANDING'
"""


def default_db() -> Path:
    """``<repo root of this script>/data/orchestrator/runs.db``."""
    return runs_db(Path(__file__).resolve().parents[1])


def _read_only_uri(db: Path) -> str:
    """A read-only URI for *db* that creates no file beside it.

    A WAL database opened ``mode=ro`` still creates its ``-wal`` and ``-shm`` sidecars when they
    are absent. With neither present every committed row is in the main file, so it is read
    ``immutable=1``; with them present (a writer is or was connected) it is read ``mode=ro``
    through them, and so sees what is still in the WAL.
    """
    sidecars = (db.with_name(f'{db.name}-wal'), db.with_name(f'{db.name}-shm'))
    flags = 'mode=ro' if any(path.exists() for path in sidecars) else 'mode=ro&immutable=1'
    return f'file:{quote(str(db))}?{flags}'


def _count(db: Path) -> tuple[int, str | None]:
    """The matching events and the newest one's timestamp; raises sqlite3.Error when unreadable."""
    conn = sqlite3.connect(_read_only_uri(db), uri=True)
    try:
        count, latest = conn.execute(_QUERY).fetchone()
    finally:
        conn.close()
    return int(count), latest


def _elided(path: str, overflow: int) -> str:
    keep = max(8, len(path) - overflow - 3)
    head = keep // 2
    return f'{path[:head]}...{path[len(path) - (keep - head):]}'


def _verdict_line(*, ok: bool, count: int, latest: str | None, db: Path, missing: str | None) -> str:
    def render(db_text: str) -> str:
        return json.dumps({
            'check': CHECK, 'ok': ok, 'cleared_passed_at_landing': count, 'latest': latest, 'db': db_text,
            'missing': missing,
        }, separators=(',', ':'))

    line = render(str(db))
    if len(line) >= LINE_LIMIT:
        line = render(_elided(str(db), len(line) - LINE_LIMIT + 1))
    return line


def main(argv: list[str] | None = None) -> int:
    parser = PredicateParser(description=(__doc__ or CHECK).splitlines()[0])
    parser.add_argument('--db', type=Path, default=default_db(), help='The runs.db to read (default: %(default)s).')
    args = parser.parse_args(argv)
    db: Path = args.db
    if not db.is_file():
        print(_verdict_line(ok=False, count=0, latest=None, db=db, missing=f'no database at {db}'))
        return EXIT_ERROR
    try:
        count, latest = _count(db)
    except sqlite3.Error as exc:
        error = f'cannot read {db}: {type(exc).__name__}: {exc}'
        print(error, file=sys.stderr)
        print(_verdict_line(ok=False, count=0, latest=None, db=db, missing=error[:200]))
        return EXIT_ERROR
    ok = count > 0
    print(_verdict_line(ok=ok, count=count, latest=latest, db=db, missing=None if ok else MISSING))
    return 0 if ok else EXIT_NOT_YET


if __name__ == '__main__':
    sys.exit(main())
