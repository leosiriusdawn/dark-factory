"""Task 7995 WORK item 4: the shadow settle rule's yield on the implementer-entry population, read-only.

Population: tasks whose FIRST ``phase_enter`` with phase ``execute`` falls in the window, the
2026-11-25 re-measure's population (task 7995 Details). Each task is settled by the coordinator's
rule (orchestrator/src/orchestrator/shadow_eval.py::ShadowCoordinator._observed_references):

* landed: the first landing at or after entry within ``--settle-hours``, direct or through a train;
* none: no such landing, and the live task record is cancelled;
* expired: everything else.

The pre-5388 rule also settled none on the first blocked or cancelled ``task_completed`` after
entry, so a landing after it was lost.

Both stores are opened only through ``mode=ro`` URIs; EventStore is never built, since its
constructor writes indexes. ``temp_store=memory`` keeps SQLite's sort scratch off the disk.

Usage::

    .venv/bin/python -I plans/live-shadow-eval-settle-yield-2026-12/measure_yield.py \\
        --window-start 2026-11-06 --window-end 2026-12-06
"""

from __future__ import annotations

import argparse
import math
import sqlite3
import statistics
import sys
from collections import Counter, defaultdict
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta

from shared.quality_series.landings import (
    LandingSource,
    UnrecognisedTrainEvent,
    parse_utc,
    recorded_landings,
)

RUNS_DB = '/home/leo/src/dark-factory/data/orchestrator/runs.db'
TASKS_DB = '/home/leo/src/dark-factory/.taskmaster/tasks/tasks.db'
PAIRS_WANTED = 12
DONE_WIP_RECOVERY = 'done_wip_recovery'
UNION_TRAIN = 'union_train'
ATTRIBUTED_PASSER = 'attributed_passer'
OLD_RULE_TERMINALS = ('blocked', 'cancelled')
REPLAN_ROLE = 'architect'

_ENTRIES = """
SELECT task_id, MIN(timestamp) FROM events
 WHERE event_type = 'phase_enter' AND phase = 'execute' AND task_id IS NOT NULL
 GROUP BY task_id
"""
_WIP_RECOVERY_LANDINGS = """
SELECT task_id, timestamp, json_extract(data, '$.merge_sha') FROM events
 WHERE event_type = 'merge_finalized'
   AND json_extract(data, '$.state') = 'done_wip_recovery'
   AND json_extract(data, '$.merge_sha') IS NOT NULL
"""
_RUN_TERMINALS = """
SELECT task_id, timestamp FROM events
 WHERE event_type = 'task_completed' AND json_extract(data, '$.outcome') IN (?, ?)
"""
_ARCHITECT_STARTS = 'SELECT task_id, started_at FROM invocations WHERE role = ?'


@dataclass(frozen=True)
class Landed:
    at: datetime
    sha: str
    via: str


@dataclass(frozen=True)
class Settled:
    task_id: str
    entry: datetime
    kind: str
    landing: Landed | None
    late_landing: Landed | None
    old_rule_kind: str
    after_run_terminal: bool
    after_replan: bool


def _readonly(path: str) -> sqlite3.Connection:
    conn = sqlite3.connect(f'file:{path}?mode=ro', uri=True)
    conn.execute('PRAGMA temp_store = memory')
    return conn


def _utc_day(text: str) -> datetime:
    parsed = datetime.fromisoformat(text)
    return parsed if parsed.tzinfo is not None else parsed.replace(tzinfo=UTC)


def _entries(runs: sqlite3.Connection, start: datetime, end: datetime) -> dict[str, datetime]:
    return {
        task_id: entry
        for task_id, stamp in runs.execute(_ENTRIES)
        if start <= (entry := parse_utc(stamp)) < end
    }


def _landings(runs: sqlite3.Connection) -> dict[str, list[Landed]]:
    recorded = recorded_landings(runs)
    members_at: defaultdict[str, set[str]] = defaultdict(set)
    for landing in recorded:
        if landing.source is LandingSource.TRAIN_MERGED:
            members_at[landing.merge_sha].add(landing.task_id)
    union_shas = {sha for sha, members in members_at.items() if len(members) > 1}
    by_task: defaultdict[str, list[Landed]] = defaultdict(list)
    for landing in recorded:
        by_task[landing.task_id].append(Landed(landing.landed_at, landing.merge_sha, _via(landing, union_shas)))
    for task_id, stamp, sha in runs.execute(_WIP_RECOVERY_LANDINGS):
        by_task[task_id].append(Landed(parse_utc(stamp), sha, DONE_WIP_RECOVERY))
    for landed in by_task.values():
        landed.sort(key=lambda landing: landing.at)
    return by_task


def _via(landing, union_shas: set[str]) -> str:
    if landing.merge_sha in union_shas:
        return UNION_TRAIN
    if landing.source is LandingSource.TRAIN_ATTRIBUTED:
        return ATTRIBUTED_PASSER
    return landing.source.value


def _stamps(rows) -> dict[str, list[datetime]]:
    by_task: defaultdict[str, list[datetime]] = defaultdict(list)
    for task_id, stamp in rows:
        by_task[str(task_id)].append(parse_utc(stamp))
    return {task_id: sorted(stamps) for task_id, stamps in by_task.items()}


def _cancelled(tasks: sqlite3.Connection) -> set[str]:
    return {str(task_id) for (task_id,) in tasks.execute("SELECT id FROM tasks WHERE status = 'cancelled'")}


def _first_at_or_after(stamps: list[datetime], at: datetime) -> datetime | None:
    return next((stamp for stamp in stamps if stamp >= at), None)


def _settle(
    task_id: str, entry: datetime, landed: list[Landed], terminals: list[datetime],
    replans: list[datetime], cancelled: bool, settle: timedelta,
) -> Settled:
    first = next((landing for landing in landed if landing.at >= entry), None)
    in_time = first if first is not None and first.at - entry <= settle else None
    kind = 'landed' if in_time else ('none' if cancelled else 'expired')
    terminal = _first_at_or_after(terminals, entry)
    if in_time is not None and (terminal is None or in_time.at <= terminal):
        old_rule_kind = 'landed'
    elif terminal is not None and terminal - entry <= settle:
        old_rule_kind = 'none'
    else:
        old_rule_kind = kind
    return Settled(
        task_id=task_id,
        entry=entry,
        kind=kind,
        landing=in_time,
        late_landing=first if first is not None and in_time is None else None,
        old_rule_kind=old_rule_kind,
        after_run_terminal=in_time is not None and terminal is not None and terminal < in_time.at,
        after_replan=in_time is not None and any(entry < start < in_time.at for start in replans),
    )


def _cells_per_pairs(yield_: float) -> str:
    return '-' if yield_ == 0 else str(math.ceil(PAIRS_WANTED / yield_))


def _report(settled: list[Settled], args: argparse.Namespace) -> None:
    n = len(settled)
    kinds = Counter(s.kind for s in settled)
    old = Counter(s.old_rule_kind for s in settled)
    landed = [s for s in settled if s.landing is not None]
    late = [s.late_landing.at - s.entry for s in settled if s.late_landing is not None]
    print(f'window [{args.window_start}, {args.window_end}) UTC, settle {args.settle_hours} h, run {datetime.now(UTC).isoformat()}')
    print(f'n (first execute entry in window): {n}')
    if n == 0:
        return
    paired, everything, pre_5388 = kinds['landed'] / n, (kinds['landed'] + kinds['none']) / n, old['landed'] / n
    print(f'settled: landed {kinds["landed"]}, none {kinds["none"]}, expired {kinds["expired"]}')
    print(f'paired yield (landed/n): {paired:.3f}')
    print(f'all-settled yield ((landed+none)/n): {everything:.3f}')
    print(f'pre-5388 rule: landed {old["landed"]}, none {old["none"]}, expired {old["expired"]}; paired yield {pre_5388:.3f}')
    print(f'cells per {PAIRS_WANTED} pairs: current rule {_cells_per_pairs(paired)}, pre-5388 rule {_cells_per_pairs(pre_5388)}')
    median = '-' if not late else f'{statistics.median(late).total_seconds() / 3600:.1f} h'
    print(f'landed later than {args.settle_hours} h: {len(late)} ({len(late) / n:.3f} of n), median delay {median}')
    via = Counter(s.landing.via for s in landed if s.landing is not None)
    print('landed via: ' + ', '.join(f'{name} {count}' for name, count in sorted(via.items())))
    print(f'landed via union train (landed-test train_union_reference class): {via[UNION_TRAIN]} ({via[UNION_TRAIN] / n:.3f} of n)')
    after_terminal = sum(s.after_run_terminal for s in landed)
    print(f'landed after a blocked/cancelled task_completed (lost to the pre-5388 rule): {after_terminal} ({after_terminal / n:.3f} of n)')
    after_replan = sum(s.after_replan for s in landed)
    print(f'landed after a re-plan ({REPLAN_ROLE} invocation after entry): {after_replan} ({after_replan / n:.3f} of n)')


def main(argv: list[str]) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument('--runs-db', default=RUNS_DB)
    parser.add_argument('--tasks-db', default=TASKS_DB)
    parser.add_argument('--window-start', required=True, help='UTC date or ISO time, inclusive')
    parser.add_argument('--window-end', required=True, help='UTC date or ISO time, exclusive')
    parser.add_argument('--settle-hours', type=float, default=168.0)
    args = parser.parse_args(argv)
    start, end = _utc_day(args.window_start), _utc_day(args.window_end)
    settle = timedelta(hours=args.settle_hours)
    latest_end = datetime.now(UTC) - settle
    if end > latest_end:
        parser.error(f'--window-end {end.isoformat()} is later than now minus --settle-hours ({latest_end.isoformat()})')
    runs, tasks = _readonly(args.runs_db), _readonly(args.tasks_db)
    try:
        landed = _landings(runs)
    except UnrecognisedTrainEvent as e:
        print(f'unrecognised train_merged events, ids {list(e.event_ids)}', file=sys.stderr)
        return 1
    terminals = _stamps(runs.execute(_RUN_TERMINALS, OLD_RULE_TERMINALS))
    replans = _stamps(runs.execute(_ARCHITECT_STARTS, (REPLAN_ROLE,)))
    cancelled = _cancelled(tasks)
    settled = [
        _settle(
            task_id, entry, landed.get(task_id, []), terminals.get(task_id, []),
            replans.get(task_id, []), task_id in cancelled, settle,
        )
        for task_id, entry in sorted(_entries(runs, start, end).items())
    ]
    _report(settled, args)
    return 0


if __name__ == '__main__':
    sys.exit(main(sys.argv[1:]))
