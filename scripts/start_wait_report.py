#!/usr/bin/env python3
"""The wait from ready to first start, by priority and by declared files (task 12593).

plans/start-on-queued-work-prd.md section 2 item 5 (Gate 2 compares a
fortnight before T10 with one after T11). The same rule applies to every
window, so two windows compare like with like.

Usage, with the checkout's own interpreter (``.venv/bin/python``) or
``uv run --project orchestrator python scripts/start_wait_report.py``::

    start_wait_report.py [--since ISO --until ISO | --days N [--until ISO]]
                         [--priority high,critical] [--project-root DIR]
                         [--events-db PATH] [--tasks-db PATH] [--json]

Both stores are opened READ-ONLY (shared.runs_read.read_runs_db for runs.db,
shared.tasks_db_readonly.connect_ro for tasks.db); a store that cannot be read
exits 2, naming it (and, for an undecodable task row, the task), and nothing
is ever created at its path. Naive timestamps are read as UTC.

DEFINITIONS

- FIRST START: a task's earliest dispatch ``lock_acquired`` anywhere in the
  event store, so a first start at or after the window's end is still known.
  Which acquires are dispatches is shared/src/shared/dispatch_acquire.py::is_dispatch_acquire.
- READY: no event records it, so it is reconstructed from the task store: the
  later of ``tasks.created_at`` and the first ``task_landings.landed_at`` of
  each dependency. A dependency with no landing adds no constraint when it is
  done or cancelled now; when it is unfinished, the task has no ready moment
  unless it started. A task whose first start came before its dependencies
  landed (a start on queued work with a dependency edge) has ready := first
  start, wait 0, and is counted in "Started before its dependencies landed".
- EXCLUDED, each counted: deterministic tasks (shared.task_fields.is_deterministic),
  tasks carrying ``metadata.milestone``, and tasks with no ``created_at``
  ("ready unknown").
- STARTED: first start in [since, until); wait = first start - ready, hours.
- WAITING AT THE END: ready < until and no dispatch before until: pending
  today with no dispatch, or first started at or after until (in-progress or
  done today). Tasks today
  cancelled, done, deferred or blocked with no dispatch are left out: no
  status history dates them.
- PRIORITY: the task store's own tier, ordered by
  shared.task_priorities.PRIORITY_TIERS, then any other tier by name,
  then 'unset' (a missing tier) last.
- DECLARED FILES: the module count of the first dispatch acquire for a started
  task, and ``len(metadata.files)`` today for a waiting one, in the classes
  0-3, 4-7, 8-15 and 16+ (the PRD's "wide" is 8+).
- FIGURES per row: started n, median, p90 and max hours; waiting n and median
  hours so far. Quantiles are nearest-rank: the value at rank ceil(q * n).
"""

from __future__ import annotations

import argparse
import json
import math
import sqlite3
import sys
from collections import Counter
from collections.abc import Iterable, Iterator, Mapping, Sequence
from contextlib import contextmanager
from dataclasses import asdict, dataclass, field
from datetime import UTC, datetime, timedelta
from enum import StrEnum
from pathlib import Path

import _checkout as _checkout
from shared.dispatch_acquire import is_dispatch_acquire
from shared.project_layout import default_project_root, runs_db, tasks_db
from shared.run_events import EventType
from shared.runs_read.events import events_of_types
from shared.runs_read.query import Absent, Read, Unreadable, read_runs_db
from shared.task_fields import is_deterministic
from shared.task_priorities import PRIORITY_TIERS
from shared.tasks_db_readonly import TaskDbUnreadable, connect_ro

UNSET = 'unset'
FILE_CLASSES: tuple[tuple[str, int, int | None], ...] = (
    ('0-3', 0, 3), ('4-7', 4, 7), ('8-15', 8, 15), ('16+', 16, None),
)
_SETTLED = frozenset({'done', 'cancelled'})


class StoreUnreadable(Exception):
    """A store could not be read; the message names its path."""


@dataclass(frozen=True)
class FirstStart:
    at: datetime
    modules: int


@dataclass(frozen=True)
class TaskFacts:
    task_id: str
    status: str
    priority: str
    created_at: datetime | None
    files: int
    deterministic: bool
    milestone: bool
    dependencies: tuple[str, ...]
    first_landing: datetime | None


@dataclass(frozen=True)
class Row:
    group: str
    started: int
    median_hours: float | None
    p90_hours: float | None
    max_hours: float | None
    waiting: int
    waiting_median_hours: float | None


class Exclusion(StrEnum):
    DETERMINISTIC = 'deterministic'
    MILESTONE = 'milestone'
    READY_UNKNOWN = 'ready_unknown'


@dataclass(frozen=True)
class Excluded:
    """How many tasks of the population each exclusion left out."""

    deterministic: int = 0
    milestone: int = 0
    ready_unknown: int = 0


@dataclass(frozen=True)
class Report:
    since: str
    until: str
    by_priority: tuple[Row, ...]
    by_files: tuple[Row, ...]
    excluded: Excluded
    started_before_dependencies_landed: int
    starts_without_task_row: int
    not_ready_at_end: int


def _aware(value: datetime) -> datetime:
    return value if value.tzinfo is not None else value.replace(tzinfo=UTC)


def _parse(value: str | None) -> datetime | None:
    if not value:
        return None
    return _aware(datetime.fromisoformat(value))


# --- readers -----------------------------------------------------------------


def read_first_starts(path: Path) -> dict[str, FirstStart]:
    """Each task's earliest dispatch ``lock_acquired`` in the event store."""
    try:
        result = read_runs_db(path, events_of_types([EventType.lock_acquired]))
    except ValueError as exc:
        raise StoreUnreadable(f'cannot decode the event store {path}: {exc}') from exc
    match result:
        case Read(value=rows):
            pass
        case Absent():
            raise StoreUnreadable(f'cannot read the event store {path}: no such file')
        case Unreadable(reason=reason):
            raise StoreUnreadable(f'cannot read the event store {path}: {reason}')
    starts: dict[str, FirstStart] = {}
    for row in rows:
        if row.task_id is None or not is_dispatch_acquire(row.data) or row.task_id in starts:
            continue
        modules = row.data.get('modules')
        starts[row.task_id] = FirstStart(
            at=_aware(row.timestamp), modules=len(modules) if isinstance(modules, list) else 0,
        )
    return starts


def read_task_facts(path: Path) -> dict[str, TaskFacts]:
    """The task store's tasks (tag master), their dependencies and first landings.

    StoreUnreadable when the store cannot be opened or queried, or a row cannot
    be decoded (malformed metadata JSON, an unparseable timestamp); the message
    names the store and the task.
    """
    try:
        conn = connect_ro(path)
    except (TaskDbUnreadable, sqlite3.Error, OSError) as exc:
        raise StoreUnreadable(f'cannot read the task store {path}: {exc}') from exc
    try:
        dependencies: dict[str, list[str]] = {}
        for task_id, depends_on in conn.execute(
            "SELECT task_id, depends_on FROM dependencies WHERE tag = 'master' ORDER BY task_id, depends_on"
        ):
            dependencies.setdefault(str(task_id), []).append(str(depends_on))
        landings: dict[str, datetime | None] = {}
        for task_id, landed_at in conn.execute('SELECT task_id, MIN(landed_at) FROM task_landings GROUP BY task_id'):
            with _naming_the_row(path, task_id):
                landings[str(task_id)] = _parse(landed_at)
        facts: dict[str, TaskFacts] = {}
        for row in conn.execute(
            "SELECT id, status, priority, metadata, created_at FROM tasks WHERE tag = 'master'"
        ):
            with _naming_the_row(path, row[0]):
                task = _task_facts(row, dependencies, landings)
            facts[task.task_id] = task
        return facts
    except sqlite3.Error as exc:
        raise StoreUnreadable(f'cannot read the task store {path}: {exc}') from exc
    finally:
        conn.close()


@contextmanager
def _naming_the_row(path: Path, task_id: object) -> Iterator[None]:
    """Turn a decode failure (ValueError, JSONDecodeError among them) into StoreUnreadable naming the task."""
    try:
        yield
    except ValueError as exc:
        raise StoreUnreadable(f'cannot decode task {task_id} in the task store {path}: {exc}') from exc


def _task_facts(
    row: tuple, dependencies: Mapping[str, list[str]], landings: Mapping[str, datetime | None],
) -> TaskFacts:
    task_id, status, priority, metadata_text, created_at = row
    metadata = json.loads(metadata_text) if metadata_text else {}
    metadata = metadata if isinstance(metadata, dict) else {}
    files = metadata.get('files')
    key = str(task_id)
    return TaskFacts(
        task_id=key,
        status=str(status),
        priority=priority or UNSET,
        created_at=_parse(created_at),
        files=len(files) if isinstance(files, list) else 0,
        deterministic=is_deterministic({'metadata': metadata}),
        milestone=bool(metadata.get('milestone')),
        dependencies=tuple(dependencies.get(key, ())),
        first_landing=landings.get(key),
    )


# --- the pure core -------------------------------------------------------------


def _quantile(values: Sequence[float], q: float) -> float | None:
    if not values:
        return None
    ordered = sorted(values)
    return ordered[max(math.ceil(q * len(ordered)), 1) - 1]


def file_class(count: int) -> str:
    for name, low, high in FILE_CLASSES:
        if count >= low and (high is None or count <= high):
            return name
    raise ValueError(f'a negative file count {count}')


@dataclass
class _Group:
    started: list[float] = field(default_factory=list)
    waiting: list[float] = field(default_factory=list)

    def row(self, name: str) -> Row:
        return Row(
            group=name,
            started=len(self.started),
            median_hours=_quantile(self.started, 0.5),
            p90_hours=_quantile(self.started, 0.9),
            max_hours=max(self.started) if self.started else None,
            waiting=len(self.waiting),
            waiting_median_hours=_quantile(self.waiting, 0.5),
        )


def _hours(delta: timedelta) -> float:
    return round(max(delta.total_seconds(), 0.0) / 3600, 1)


def _priority_order(tier: str) -> tuple[int, str]:
    if tier in PRIORITY_TIERS:
        return (PRIORITY_TIERS.index(tier), tier)
    return (len(PRIORITY_TIERS) + (1 if tier == UNSET else 0), tier)


@dataclass(frozen=True)
class _Ready:
    """A task's reconstructed ready moment, and the dependency facts it came from."""

    at: datetime
    landings: tuple[datetime, ...]
    unlanded: bool
    """Some dependency, unfinished today, has no landing."""


def _ready(created_at: datetime, dependencies: Iterable[str], facts: Mapping[str, TaskFacts]) -> _Ready:
    """READY in the module docstring: the later of filing and each dependency's first landing."""
    landings: list[datetime] = []
    unlanded = False
    for dependency_id in dependencies:
        dependency = facts.get(dependency_id)
        if dependency is not None and dependency.first_landing is not None:
            landings.append(dependency.first_landing)
        elif dependency is None or dependency.status not in _SETTLED:
            unlanded = True
    return _Ready(at=max([created_at, *landings]), landings=tuple(landings), unlanded=unlanded)


def _waiting_at_end(task: TaskFacts, start: FirstStart | None, until: datetime) -> bool:
    """WAITING AT THE END's population: pending with no dispatch, or first started at or after *until*."""
    return (start is None and task.status == 'pending') or (start is not None and start.at >= until)


def _exclusion(task: TaskFacts) -> Exclusion | None:
    if task.deterministic:
        return Exclusion.DETERMINISTIC
    if task.milestone:
        return Exclusion.MILESTONE
    if task.created_at is None:
        return Exclusion.READY_UNKNOWN
    return None


def wait_report(
    starts: Mapping[str, FirstStart],
    facts: Mapping[str, TaskFacts],
    *,
    since: datetime,
    until: datetime,
    priorities: Iterable[str] | None = None,
) -> Report:
    """The two tables and the diagnostic counts for the window [since, until)."""
    wanted = frozenset(priorities) if priorities is not None else None
    by_priority: dict[str, _Group] = {}
    by_files: dict[str, _Group] = {}
    excluded: Counter[Exclusion] = Counter()
    before_dependencies = not_ready = 0

    def groups(priority: str, files: int) -> tuple[_Group, _Group]:
        return by_priority.setdefault(priority, _Group()), by_files.setdefault(file_class(files), _Group())

    for task in facts.values():
        start = starts.get(task.task_id)
        started = start if start is not None and since <= start.at < until else None
        if started is None and not _waiting_at_end(task, start, until):
            continue
        if task.created_at is not None and task.created_at >= until:
            continue
        if wanted is not None and task.priority not in wanted:
            continue
        exclusion = _exclusion(task)
        if exclusion is not None or task.created_at is None:
            excluded[exclusion or Exclusion.READY_UNKNOWN] += 1
            continue
        ready = _ready(task.created_at, task.dependencies, facts)
        if started is not None:
            early = ready.unlanded or any(landed > started.at for landed in ready.landings)
            before_dependencies += early
            hours = _hours(started.at - (started.at if early else ready.at))
            for group in groups(task.priority, started.modules):
                group.started.append(hours)
        elif ready.unlanded:
            not_ready += 1
        elif ready.at < until:
            for group in groups(task.priority, task.files):
                group.waiting.append(_hours(until - ready.at))
    class_order = [name for name, _low, _high in FILE_CLASSES]
    return Report(
        since=since.isoformat(),
        until=until.isoformat(),
        by_priority=tuple(by_priority[name].row(name) for name in sorted(by_priority, key=_priority_order)),
        by_files=tuple(by_files[name].row(name) for name in sorted(by_files, key=class_order.index)),
        excluded=Excluded(**{str(kind): count for kind, count in excluded.items()}),
        started_before_dependencies_landed=before_dependencies,
        starts_without_task_row=sum(
            1 for task_id, start in starts.items() if since <= start.at < until and task_id not in facts
        ),
        not_ready_at_end=not_ready,
    )


# --- rendering ------------------------------------------------------------------

_HEADER = ('group', 'started', 'median_h', 'p90_h', 'max_h', 'waiting', 'wait_median_h')


def _cell(value: float | None) -> str:
    return '-' if value is None else f'{value:.1f}'


def _render_table(title: str, rows: Sequence[Row]) -> list[str]:
    lines = [title, '  '.join(f'{name:>{max(len(name), 8)}}' for name in _HEADER)]
    for row in rows:
        cells = (
            row.group, str(row.started), _cell(row.median_hours), _cell(row.p90_hours),
            _cell(row.max_hours), str(row.waiting), _cell(row.waiting_median_hours),
        )
        lines.append('  '.join(f'{cell:>{max(len(name), 8)}}' for cell, name in zip(cells, _HEADER, strict=True)))
    return [*lines, '']


def render_text(report: Report) -> str:
    excluded = report.excluded
    lines = [
        f'Ready-to-first-start wait, {report.since} to {report.until}',
        '',
        *_render_table('By priority', report.by_priority),
        *_render_table('By declared files', report.by_files),
        f'Excluded: deterministic {excluded.deterministic}, milestone {excluded.milestone}, '
        f'ready unknown {excluded.ready_unknown}',
        f'Started before its dependencies landed: {report.started_before_dependencies_landed}',
        f'Starts with no task-store row: {report.starts_without_task_row}',
        f'Not ready at the end (an unfinished dependency never landed): {report.not_ready_at_end}',
    ]
    return '\n'.join(lines) + '\n'


def render_json(report: Report) -> str:
    return json.dumps(asdict(report), indent=2) + '\n'


# --- CLI ------------------------------------------------------------------------


def _parse_arguments(argv: Sequence[str] | None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0] if __doc__ else None)
    window = parser.add_mutually_exclusive_group()
    window.add_argument('--since', type=_parse, help='window start, ISO 8601 (naive is UTC)')
    window.add_argument('--days', type=float, default=14.0, help='window length ending at --until (default 14)')
    parser.add_argument('--until', type=_parse, help='window end, ISO 8601 (default now)')
    parser.add_argument('--priority', help='comma-separated tiers to restrict the population to')
    parser.add_argument('--project-root', type=Path, default=None)
    parser.add_argument('--events-db', type=Path, default=None, help='runs.db (default under --project-root)')
    parser.add_argument('--tasks-db', type=Path, default=None, help='tasks.db (default under --project-root)')
    parser.add_argument('--json', action='store_true', help='print the report as JSON')
    return parser.parse_args(argv)


def main(argv: Sequence[str] | None = None) -> int:
    args = _parse_arguments(argv)
    until = args.until or datetime.now(UTC)
    since = args.since or until - timedelta(days=args.days)
    root = args.project_root or default_project_root()
    events_path = args.events_db or runs_db(root)
    tasks_path = args.tasks_db or tasks_db(root)
    priorities = [tier.strip() for tier in args.priority.split(',') if tier.strip()] if args.priority else None
    try:
        starts = read_first_starts(events_path)
        facts = read_task_facts(tasks_path)
    except StoreUnreadable as exc:
        print(f'start_wait_report: {exc}', file=sys.stderr)
        return 2
    report = wait_report(starts, facts, since=since, until=until, priorities=priorities)
    sys.stdout.write(render_json(report) if args.json else render_text(report))
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
