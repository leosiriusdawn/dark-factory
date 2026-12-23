#!/usr/bin/env python3
"""The follow-up filing shape observation report, per project (task 8421).

plans/follow-up-filing-shape-prd.md §6 row θ and §3 decision 17: fourteen days
after the integration gate ι, report what the follow-up filing shape's
producers (α..η) wrote, and mark every series whose producer has never written
as such, a state distinct from a measured zero. This script is the INV-13 proof
that each producer wrote in production.

Usage, with the checkout's own interpreter (``.venv/bin/python``) or
``uv run --project shared python scripts/followup_filing_shape_report.py``::

    followup_filing_shape_report.py [--project-root DIR ...]
                                    [--since ISO --until ISO | --days N [--until ISO]]
                                    [--combine-audit PATH] [--json]

Every store is opened READ-ONLY: tasks.db through
shared.tasks_db_readonly.connect_ro, runs.db through
shared.runs_read.query.read_runs_db, and the combine audit as a plain read.
Nothing is ever created at a store's path.

DEFINITIONS

- WINDOW: [since, until), timezone-aware ISO 8601 ('Z' accepted). The default
  is the 14 days ending now; ``--days N`` sets the length ending at --until.
- PROJECT: one ``--project-root``; default the roots DASHBOARD_KNOWN_PROJECT_ROOTS
  lists, else the main checkout. Its project id is
  shared.project_id.project_id_for_root(root), which is also the ``project_id``
  its combine-audit rows carry.
- STORES: ``<root>/.taskmaster/tasks/tasks.db`` (tasks and dependency edges,
  tag master), ``<root>/data/orchestrator/runs.db`` (events), and the one
  combine audit fused-memory's TaskInterceptor appends for every project
  (fused-memory/src/fused_memory/middleware/task_interceptor.py::_combine_audit_path),
  default ``<main checkout>/data/combine_audit.jsonl``.
- PRODUCER CENSUS: each producer's ALL-TIME record count in the project's
  stores. A series whose producer counts 0 reads "producer has not written";
  one whose producer wrote but not inside the window reads a measured zero.
  An absent runs.db or combine audit counts 0 (no producer has written it).
  - α declared_scope_stamps: tasks carrying metadata.declared_scope.
  - β followup_items: tasks carrying metadata.followup_items.
  - γ combine_item_fields: this project's combine-audit rows carrying items_before.
  - δ batch_internal_folds: this project's combine-audit rows with batch_internal true.
  - ε followup_hold_records: tasks carrying metadata.followup_holder (the holder
    marker) or metadata.followup_hold (a hold record).
  - ζ followup_hold_promotions: metadata.followup_hold records carrying promoted.
  - η declared_scope_outcome_events: runs.db declared_scope_outcome events.
  - merge_finalized_events: runs.db merge_finalized events, the orchestrator
    merge lane's record of a landing (no PRD leaf; it gates the landings series).
  The fused-memory hold events (followup_held, followup_promoted,
  followup_hold_backfilled) live in the reconciliation event buffer, which
  deletes drained rows after about an hour, so the hold series prove their
  producer by the durable tasks.db records instead.
- UNDECODABLE: a task whose metadata is not a JSON object is counted, never
  read; a combine-audit line that is not a JSON object with an ISO ``ts`` is
  counted (file-wide, since no project can be read from it), never fatal.
- QUANTILES are nearest-rank: the value at rank ceil(q * n) of the sorted values.

SERIES, each gated by the producer named in brackets:

- BUNDLES FILED [β]: a bundle is a task whose metadata.followup_items, read by
  shared.followup_items.read_items, holds at least one item. It is filed in the
  window when tasks.created_at is. Figures: bundles filed, items filed, items
  per bundle p50 / p90 over the bundles filed; and, over all time, bundles with
  no created_at (filing time unknown) and tasks whose followup_items does not
  decode (undecodable, kept out of every other figure).
- LANDINGS AND VERIFIES [merge_finalized_events], S4's and S5's rules so the
  baselines compare like for like:
  - a task's LANDING is its first merge_finalized with data.state 'done'; it
    counts when that falls in the window;
  - a LOW-FU landing is a landed task with priority low or polish and
    metadata.source 'agent-followup' (S5's strict rule); a BUNDLE landing is a
    landed task whose followup_items holds at least one item;
  - one TASK VERIFY is a verify_admission_plan for that task_id with data.role
    'task', data.outcome 'returned' and at least one data.legs[] slot_held, at
    or before the landing (S4: the admission plan is emitted for pass and fail
    alike); one MERGE VERIFY is a merge_verify for that task_id at or before it;
  - figures: all landings; low-FU landings, also scaled to S5's 31.5-day
    window; bundle landings and their items; mean task, merge and total
    verifies per landing over all, low-FU and bundle landings, beside the
    baseline;
  - COVERAGE, per population: the landings with at least one counted task
    verify, and those with at least one merge verify. A landing with no such
    event counts 0 verifies, so where coverage falls short of the landings the
    means are a floor on what the events record (S4 reported its zero-plan
    share as a caveat the same way).
  S5 counted landings that landed files, read from git; this counts
  merge_finalized done, which is S4's landing rule.
- HELD POPULATION [ε]: a HOLDER is a task carrying metadata.followup_holder.
  HELD NOW is the tasks whose status is in shared.task_statuses.ACTIVE and that
  carry a dependency edge onto a holder; the edge is the authority (PRD §10
  one-fact-one-home), so a hold record with no edge is history, never held now.
  Its pending subset is the dashboard burndown's held series. Figures: held now
  and its pending subset, today, beside the §2 backfill baseline; NEWLY HELD,
  the metadata.followup_hold records (shared.followup_hold_records.FollowupHold)
  whose held_at is in the window; undecodable hold records, all time.
- PROMOTIONS BY CAUSE [ζ]: the decodable hold records' promoted.by, in
  shared.followup_hold_records.PromotionCause order with every cause listed,
  all time and with promoted.at in the window.
- DECLARED-SCOPE CONFUSION TABLE [η]: the declared_scope_outcome events in the
  window, one row per declared population:
  - the bands of shared.declared_scope.DeclaredScopeBand in its order, with
    'moderate' split by files_at_stamp: at most V1_NARROW_MAX_FILES files means
    the band came from the 6000-char text term (open question 3), otherwise it
    came from the file count;
  - then 'undeclared' (no files declared, open question 4) and 'unstamped'
    (band null: a task filed before the stamp existed), each its own row.
  Columns are PRD1-G §2.3's calibration cuts on lines_nontest (<= 20, 21-300,
  > 300), 'unmeasured' for a null lines_nontest (never read as 0), and the
  median of the measured values. An event whose band names no DeclaredScopeBand
  is counted as unrecognised, outside every row.
- CURATOR COMBINES [γ]: this project's combine-audit rows carrying the item
  fields (items_before; a legacy row without them is left out), with ts in the
  window. A combine is a row whose action is 'combine' (a row with no action
  predates the drop action and was a combine): APPLIED without a
  refused_reason, REFUSED with one. ITEMS FOLDED is the sum of
  len(items_after) - len(items_before) over the applied combines. Undecodable
  audit lines are counted file-wide.
- WITHIN-BATCH FOLDS [δ]: of those rows, the ones with batch_internal true:
  applied within-batch combines, and within-batch drops (action 'drop').

BASELINES (BASELINES below, one row per baselined project; any other project
prints "no baseline"):

- low-FU landings per 31.5-day window, S5 (2026-10-02 to 11-02): df 230,
  reify 151, sc 553, scp 402. plans/portfolio-review-2026-11-01/followups/task-shape.md
  §7 and task-shape-seats/S5.md; df's also in plans/follow-up-filing-shape-prd.md §6 row θ.
- task and merge verifies per landing, S4: df 2.58 + 1.36, reify 2.38 + 1.14,
  sc 2.59 + 1.01, scp 2.36 + 1.04. task-shape.md §3 and task-shape-seats/S4.md.
- held at the hold's first backfill: df 1,332, reify 6, sc 26, scp 91.
  plans/follow-up-filing-shape-prd.md §2.
  (task-shape.md and its seats live untracked in the main checkout.)

EXIT CODES: 0 when the report printed; 2 on a usage error, no resolvable
project root, an absent or unreadable tasks.db, or an unreadable runs.db or
combine audit, naming the path on stderr.
"""

from __future__ import annotations

import argparse
import json
import math
import sqlite3
import sys
from collections.abc import Callable, Mapping, Sequence
from dataclasses import asdict, dataclass, field
from datetime import UTC, datetime, timedelta
from enum import StrEnum
from functools import cached_property
from pathlib import Path
from types import MappingProxyType
from typing import get_args

import _checkout as _checkout
from pydantic import ValidationError
from shared.declared_scope import (
    DECLARED_SCOPE_METADATA_KEY,
    V1_MODERATE_MAX_FILES,
    V1_NARROW_MAX_FILES,
    V1_TEXT_CHARS_LIMIT,
    DeclaredScopeBand,
)
from shared.followup_hold_records import (
    FOLLOWUP_HOLD_METADATA_KEY,
    FOLLOWUP_HOLDER_METADATA_KEY,
    FollowupHold,
    PromotionCause,
)
from shared.followup_items import FOLLOWUP_ITEMS_METADATA_KEY, FollowupBundleInvalid, read_items
from shared.project_id import project_id_for_root
from shared.project_layout import (
    CheckoutRootError,
    default_project_root,
    known_project_roots,
    runs_db,
    tasks_db,
)
from shared.run_events import EventType
from shared.runs_read.events import EventRow, events_of_types
from shared.runs_read.query import Absent, Read, Unreadable, read_runs_db
from shared.task_metadata_wire import coerce_task_metadata
from shared.task_statuses import ACTIVE, TaskStatus
from shared.tasks_db_readonly import TaskDbUnreadable, connect_ro

_PROG = 'followup_filing_shape_report'
_DEFAULT_DAYS = 14.0
_EVENT_TYPES = (
    EventType.merge_finalized,
    EventType.verify_admission_plan,
    EventType.merge_verify,
    EventType.declared_scope_outcome,
)


class StoreUnreadable(Exception):
    """A store could not be read; the message names its path."""


# --- the record model ----------------------------------------------------------


@dataclass(frozen=True)
class Window:
    since: datetime
    until: datetime

    def holds(self, at: datetime | None) -> bool:
        return at is not None and self.since <= at < self.until


@dataclass(frozen=True)
class TaskRecord:
    task_id: str
    status: str
    priority: str | None
    created_at: datetime | None
    metadata: Mapping[str, object] | None
    """None when the stored metadata is not a JSON object (undecodable)."""


@dataclass(frozen=True)
class AuditRow:
    at: datetime
    data: Mapping[str, object]


@dataclass(frozen=True)
class CombineAudit:
    rows: tuple[AuditRow, ...]
    undecodable: int


@dataclass(frozen=True)
class Project:
    project_id: str
    root: Path
    tasks: Mapping[str, TaskRecord]
    edges: tuple[tuple[str, str], ...]
    """(task_id, depends_on) dependency edges."""
    events: Mapping[EventType, tuple[EventRow, ...]]
    audit: tuple[AuditRow, ...]
    """This project's combine-audit rows."""
    audit_undecodable: int
    """Undecodable combine-audit lines, file-wide."""

    def metadata_of(self, key: str) -> list[tuple[TaskRecord, object]]:
        """(task, value) for every decodable task carrying metadata *key*."""
        return [
            (task, task.metadata[key])
            for task in self.tasks.values()
            if task.metadata is not None and key in task.metadata
        ]

    @property
    def undecodable_metadata(self) -> int:
        return sum(1 for task in self.tasks.values() if task.metadata is None)

    @cached_property
    def holds(self) -> tuple[tuple[FollowupHold, ...], int]:
        """The decodable metadata.followup_hold records, and how many do not decode; decoded once."""
        holds: list[FollowupHold] = []
        undecodable = 0
        for _task, value in self.metadata_of(FOLLOWUP_HOLD_METADATA_KEY):
            try:
                holds.append(FollowupHold.model_validate(value))
            except ValidationError:
                undecodable += 1
        return tuple(holds), undecodable


# --- readers -------------------------------------------------------------------


def _parse_time(value: object) -> datetime | None:
    """An aware datetime from ISO text, naive read as UTC; None when absent or unparseable."""
    if not isinstance(value, str) or not value:
        return None
    try:
        parsed = datetime.fromisoformat(value)
    except ValueError:
        return None
    return parsed if parsed.tzinfo is not None else parsed.replace(tzinfo=UTC)


def read_tasks(path: Path) -> tuple[dict[str, TaskRecord], tuple[tuple[str, str], ...]]:
    """The task store's tasks (tag master) and dependency edges."""
    try:
        conn = connect_ro(path)
    except (TaskDbUnreadable, sqlite3.Error, OSError) as exc:
        raise StoreUnreadable(f'cannot read the task store {path}: {exc}') from exc
    try:
        tasks = {
            str(task_id): TaskRecord(
                task_id=str(task_id),
                status=str(status),
                priority=priority,
                created_at=_parse_time(created_at),
                metadata=coerce_task_metadata(metadata),
            )
            for task_id, status, priority, metadata, created_at in conn.execute(
                "SELECT id, status, priority, metadata, created_at FROM tasks WHERE tag = 'master'"
            )
        }
        edges = tuple(
            (str(task_id), str(depends_on))
            for task_id, depends_on in conn.execute(
                "SELECT task_id, depends_on FROM dependencies WHERE tag = 'master' ORDER BY task_id, depends_on"
            )
        )
    except sqlite3.Error as exc:
        raise StoreUnreadable(f'cannot read the task store {path}: {exc}') from exc
    finally:
        conn.close()
    return tasks, edges


def read_events(path: Path) -> dict[EventType, tuple[EventRow, ...]]:
    """The report's event types from runs.db, by type; all empty when runs.db is absent."""
    try:
        result = read_runs_db(path, events_of_types(_EVENT_TYPES))
    except ValueError as exc:
        raise StoreUnreadable(f'cannot decode the event store {path}: {exc}') from exc
    match result:
        case Read(value=rows):
            pass
        case Absent():
            rows = []
        case Unreadable(reason=reason):
            raise StoreUnreadable(f'cannot read the event store {path}: {reason}')
    by_type: dict[EventType, list[EventRow]] = {event_type: [] for event_type in _EVENT_TYPES}
    for row in rows:
        if isinstance(row.event_type, EventType) and row.event_type in by_type:
            by_type[row.event_type].append(row)
    return {event_type: tuple(found) for event_type, found in by_type.items()}


@dataclass(frozen=True)
class _AuditLine:
    project_id: object
    row: AuditRow


def read_combine_audit(path: Path) -> tuple[list[_AuditLine], int]:
    """Every decodable combine-audit line, and the count of undecodable ones; ([], 0) when absent."""
    try:
        text = path.read_text(encoding='utf-8', errors='replace')
    except FileNotFoundError:
        return [], 0
    except OSError as exc:
        raise StoreUnreadable(f'cannot read the combine audit {path}: {exc}') from exc
    lines: list[_AuditLine] = []
    undecodable = 0
    for raw in text.splitlines():
        if not raw.strip():
            continue
        try:
            data = json.loads(raw)
        except ValueError:
            data = None
        at = _parse_time(data.get('ts')) if isinstance(data, dict) else None
        if not isinstance(data, dict) or at is None:
            undecodable += 1
            continue
        lines.append(_AuditLine(project_id=data.get('project_id'), row=AuditRow(at=at, data=data)))
    return lines, undecodable


def load_project(root: Path, project_id: str, audit: tuple[Sequence[_AuditLine], int]) -> Project:
    tasks, edges = read_tasks(tasks_db(root))
    lines, undecodable = audit
    return Project(
        project_id=project_id,
        root=root,
        tasks=tasks,
        edges=edges,
        events=read_events(runs_db(root)),
        audit=tuple(line.row for line in lines if line.project_id == project_id),
        audit_undecodable=undecodable,
    )


# --- the producer census ---------------------------------------------------------


class Producer(StrEnum):
    DECLARED_SCOPE_STAMPS = 'declared_scope_stamps'
    FOLLOWUP_ITEMS = 'followup_items'
    COMBINE_ITEM_FIELDS = 'combine_item_fields'
    BATCH_INTERNAL_FOLDS = 'batch_internal_folds'
    FOLLOWUP_HOLD_RECORDS = 'followup_hold_records'
    FOLLOWUP_HOLD_PROMOTIONS = 'followup_hold_promotions'
    DECLARED_SCOPE_OUTCOME_EVENTS = 'declared_scope_outcome_events'
    MERGE_FINALIZED_EVENTS = 'merge_finalized_events'


@dataclass(frozen=True)
class ProducerSpec:
    leaf: str
    writes: str
    count: Callable[[Project], int]


def _promotions(project: Project) -> int:
    return sum(
        1 for _task, hold in project.metadata_of(FOLLOWUP_HOLD_METADATA_KEY)
        if isinstance(hold, dict) and hold.get('promoted') is not None
    )


PRODUCERS: Mapping[Producer, ProducerSpec] = {
    Producer.DECLARED_SCOPE_STAMPS: ProducerSpec(
        'α', 'tasks.db metadata.declared_scope stamps',
        lambda project: len(project.metadata_of(DECLARED_SCOPE_METADATA_KEY)),
    ),
    Producer.FOLLOWUP_ITEMS: ProducerSpec(
        'β', 'tasks.db metadata.followup_items lists',
        lambda project: len(project.metadata_of(FOLLOWUP_ITEMS_METADATA_KEY)),
    ),
    Producer.COMBINE_ITEM_FIELDS: ProducerSpec(
        'γ', 'combine-audit rows carrying items_before',
        lambda project: sum(1 for row in project.audit if 'items_before' in row.data),
    ),
    Producer.BATCH_INTERNAL_FOLDS: ProducerSpec(
        'δ', 'combine-audit rows with batch_internal true',
        lambda project: sum(1 for row in project.audit if row.data.get('batch_internal') is True),
    ),
    Producer.FOLLOWUP_HOLD_RECORDS: ProducerSpec(
        'ε', 'tasks.db metadata.followup_holder markers and metadata.followup_hold records',
        lambda project: len({
            task.task_id
            for key in (FOLLOWUP_HOLDER_METADATA_KEY, FOLLOWUP_HOLD_METADATA_KEY)
            for task, _value in project.metadata_of(key)
        }),
    ),
    Producer.FOLLOWUP_HOLD_PROMOTIONS: ProducerSpec(
        'ζ', 'tasks.db metadata.followup_hold.promoted records', _promotions,
    ),
    Producer.DECLARED_SCOPE_OUTCOME_EVENTS: ProducerSpec(
        'η', 'runs.db declared_scope_outcome events',
        lambda project: len(project.events[EventType.declared_scope_outcome]),
    ),
    Producer.MERGE_FINALIZED_EVENTS: ProducerSpec(
        'merge lane', 'runs.db merge_finalized events',
        lambda project: len(project.events[EventType.merge_finalized]),
    ),
}


def producer_census(project: Project) -> dict[Producer, int]:
    """Each producer's all-time record count in *project*'s stores."""
    return {producer: spec.count(project) for producer, spec in PRODUCERS.items()}


# --- series ----------------------------------------------------------------------


class SeriesState(StrEnum):
    MEASURED = 'measured'
    PRODUCER_NOT_WRITTEN = 'producer_not_written'


def quantile(values: Sequence[int], q: float) -> int | None:
    """Nearest rank: the value at rank ceil(q * n) of the sorted *values*; None when there are none."""
    if not values:
        return None
    ordered = sorted(values)
    return ordered[max(math.ceil(q * len(ordered)), 1) - 1]


def _cell(value: object) -> str:
    return '-' if value is None else str(value)


def markdown_table(header: Sequence[str], rows: Sequence[Sequence[object]]) -> list[str]:
    return [
        f'| {" | ".join(header)} |',
        f'|{"---|" * len(header)}',
        *(f'| {" | ".join(_cell(value) for value in row)} |' for row in rows),
    ]


@dataclass(frozen=True)
class BundleFigures:
    filed: int
    items_filed: int
    items_per_bundle_p50: int | None
    items_per_bundle_p90: int | None
    filing_time_unknown: int
    undecodable: int

    def markdown(self) -> list[str]:
        return markdown_table(
            ('bundles filed', 'items filed', 'items/bundle p50', 'items/bundle p90',
             'filing time unknown (all time)', 'undecodable (all time)'),
            [(self.filed, self.items_filed, self.items_per_bundle_p50, self.items_per_bundle_p90,
              self.filing_time_unknown, self.undecodable)],
        )


def bundle_items(value: object) -> int | None:
    """How many items a stored followup_items *value* holds; None when it does not decode."""
    try:
        return len(read_items({FOLLOWUP_ITEMS_METADATA_KEY: value}))
    except FollowupBundleInvalid:
        return None


def measure_bundles(project: Project, window: Window) -> BundleFigures:
    """BUNDLES FILED in the module docstring."""
    filed: list[int] = []
    unknown = undecodable = 0
    for task, value in project.metadata_of(FOLLOWUP_ITEMS_METADATA_KEY):
        items = bundle_items(value)
        if items is None:
            undecodable += 1
        elif items and task.created_at is None:
            unknown += 1
        elif items and window.holds(task.created_at):
            filed.append(items)
    return BundleFigures(
        filed=len(filed),
        items_filed=sum(filed),
        items_per_bundle_p50=quantile(filed, 0.5),
        items_per_bundle_p90=quantile(filed, 0.9),
        filing_time_unknown=unknown,
        undecodable=undecodable,
    )


@dataclass(frozen=True)
class Baseline:
    """One project's pre-shape baselines; the module docstring's BASELINES cites each."""

    low_fu_landings_per_s5_window: int
    task_verifies_per_landing: float
    merge_verifies_per_landing: float
    backfill_held: int
    total_verifies_per_landing: float = field(init=False)
    """Task plus merge verifies per landing, derived; a field so the JSON payload carries it."""

    def __post_init__(self) -> None:
        object.__setattr__(
            self, 'total_verifies_per_landing',
            round(self.task_verifies_per_landing + self.merge_verifies_per_landing, 2),
        )


S5_WINDOW_DAYS = 31.5
BASELINES: Mapping[str, Baseline] = MappingProxyType({
    'dark_factory': Baseline(230, 2.58, 1.36, 1332),
    'reify': Baseline(151, 2.38, 1.14, 6),
    'solar_challenge': Baseline(553, 2.59, 1.01, 26),
    'solar_challenge_platform': Baseline(402, 2.36, 1.04, 91),
})
LOW_FU_PRIORITIES = frozenset({'low', 'polish'})
FOLLOWUP_SOURCE = 'agent-followup'


@dataclass(frozen=True)
class VerifyMeans:
    landings: int
    with_task_verify: int
    """Landings with at least one counted task verify at or before the landing."""
    with_merge_verify: int
    """Landings with at least one merge verify at or before the landing."""
    task_verifies: float | None
    merge_verifies: float | None
    total_verifies: float | None


@dataclass(frozen=True)
class LandingFigures:
    landings: int
    low_fu_landings: int
    low_fu_landings_per_s5_window: float
    bundle_landings: int
    items_landed: int
    all_verifies: VerifyMeans
    low_fu_verifies: VerifyMeans
    bundle_verifies: VerifyMeans
    baseline: Baseline | None

    def markdown(self) -> list[str]:
        def means(name: str, row: VerifyMeans) -> tuple[object, ...]:
            return (name, row.landings, row.with_task_verify, row.with_merge_verify,
                    row.task_verifies, row.merge_verifies, row.total_verifies)

        baseline = self.baseline
        baseline_row = (
            ('S4 baseline', '-', '-', '-', baseline.task_verifies_per_landing,
             baseline.merge_verifies_per_landing, baseline.total_verifies_per_landing)
            if baseline is not None else ('S4 baseline', 'no baseline', '-', '-', '-', '-', '-')
        )
        s5 = baseline.low_fu_landings_per_s5_window if baseline is not None else 'no baseline'
        return [
            f'Low-FU landings in window: {self.low_fu_landings}; scaled to S5\'s {S5_WINDOW_DAYS}-day '
            f'window: {self.low_fu_landings_per_s5_window}; S5 baseline: {s5}.',
            f'Bundle landings in window: {self.bundle_landings}, carrying {self.items_landed} items.',
            '',
            *markdown_table(
                ('landings', 'n', 'with a task verify', 'with a merge verify',
                 'task verifies / landing', 'merge verifies / landing', 'total / landing'),
                [means('all', self.all_verifies), means('low-FU', self.low_fu_verifies),
                 means('bundle', self.bundle_verifies), baseline_row],
            ),
            '',
            'Coverage: a landing with no verify event the rule counts adds 0 to the means. When the '
            '"with a" columns fall short of n, the means are a floor on what the events record, '
            'not a like-for-like comparison with S4.',
            '',
            'S5 counted landings that landed files, read from git; a landing here is the first '
            'merge_finalized done, which is S4\'s rule.',
        ]


def _aware(at: datetime) -> datetime:
    return at if at.tzinfo is not None else at.replace(tzinfo=UTC)


def first_landings(project: Project) -> dict[str, datetime]:
    """Each task's first merge_finalized with data.state 'done'."""
    landed: dict[str, datetime] = {}
    for row in project.events[EventType.merge_finalized]:
        if row.task_id is None or row.data.get('state') != 'done':
            continue
        at = _aware(row.timestamp)
        if row.task_id not in landed or at < landed[row.task_id]:
            landed[row.task_id] = at
    return landed


def is_task_verify(row: EventRow) -> bool:
    """S4's one task verify: an admission plan for a task, returned, with a granted leg."""
    legs = row.data.get('legs')
    return (
        row.data.get('role') == 'task'
        and row.data.get('outcome') == 'returned'
        and isinstance(legs, list)
        and any(isinstance(leg, Mapping) and leg.get('slot_held') is True for leg in legs)
    )


def _times_by_task(rows: Sequence[EventRow]) -> dict[str, list[datetime]]:
    times: dict[str, list[datetime]] = {}
    for row in rows:
        if row.task_id is not None:
            times.setdefault(row.task_id, []).append(_aware(row.timestamp))
    return times


def _mean(values: Sequence[int]) -> float | None:
    return round(sum(values) / len(values), 2) if values else None


def _verify_means(
    landings: Mapping[str, datetime],
    task_verifies: Mapping[str, Sequence[datetime]],
    merge_verifies: Mapping[str, Sequence[datetime]],
) -> VerifyMeans:
    def before(times: Mapping[str, Sequence[datetime]], task_id: str, landed: datetime) -> int:
        return sum(1 for at in times.get(task_id, ()) if at <= landed)

    tasks = [before(task_verifies, task_id, landed) for task_id, landed in landings.items()]
    merges = [before(merge_verifies, task_id, landed) for task_id, landed in landings.items()]
    return VerifyMeans(
        landings=len(landings),
        with_task_verify=sum(1 for count in tasks if count > 0),
        with_merge_verify=sum(1 for count in merges if count > 0),
        task_verifies=_mean(tasks),
        merge_verifies=_mean(merges),
        total_verifies=_mean([task + merge for task, merge in zip(tasks, merges, strict=True)]),
    )


def is_low_fu(task: TaskRecord) -> bool:
    return (
        task.priority in LOW_FU_PRIORITIES
        and task.metadata is not None
        and task.metadata.get('source') == FOLLOWUP_SOURCE
    )


def landed_items(task: TaskRecord) -> int:
    """How many follow-up items *task* carries; 0 for none or an undecodable bundle."""
    if task.metadata is None or FOLLOWUP_ITEMS_METADATA_KEY not in task.metadata:
        return 0
    return bundle_items(task.metadata[FOLLOWUP_ITEMS_METADATA_KEY]) or 0


def measure_landings(project: Project, window: Window) -> LandingFigures:
    """LANDINGS AND VERIFIES in the module docstring."""
    landings = {
        task_id: landed
        for task_id, landed in first_landings(project).items()
        if window.holds(landed) and task_id in project.tasks
    }
    low_fu = {task_id: at for task_id, at in landings.items() if is_low_fu(project.tasks[task_id])}
    items = {task_id: landed_items(project.tasks[task_id]) for task_id in landings}
    bundles = {task_id: at for task_id, at in landings.items() if items[task_id] > 0}
    task_verifies = _times_by_task(
        [row for row in project.events[EventType.verify_admission_plan] if is_task_verify(row)]
    )
    merge_verifies = _times_by_task(project.events[EventType.merge_verify])
    window_days = (window.until - window.since).total_seconds() / 86400
    return LandingFigures(
        landings=len(landings),
        low_fu_landings=len(low_fu),
        low_fu_landings_per_s5_window=round(len(low_fu) * S5_WINDOW_DAYS / window_days, 1),
        bundle_landings=len(bundles),
        items_landed=sum(items[task_id] for task_id in bundles),
        all_verifies=_verify_means(landings, task_verifies, merge_verifies),
        low_fu_verifies=_verify_means(low_fu, task_verifies, merge_verifies),
        bundle_verifies=_verify_means(bundles, task_verifies, merge_verifies),
        baseline=BASELINES.get(project.project_id),
    )


@dataclass(frozen=True)
class HeldFigures:
    held_now: int
    held_now_pending: int
    baseline_backfill_held: int | None
    newly_held: int
    undecodable: int

    def markdown(self) -> list[str]:
        baseline = self.baseline_backfill_held if self.baseline_backfill_held is not None else 'no baseline'
        return markdown_table(
            ('held now', 'of which pending', '§2 backfill baseline', 'newly held in window',
             'undecodable hold records (all time)'),
            [(self.held_now, self.held_now_pending, baseline, self.newly_held, self.undecodable)],
        )


@dataclass(frozen=True)
class PromotionFigures:
    all_time: dict[str, int]
    in_window: dict[str, int]

    def markdown(self) -> list[str]:
        return markdown_table(
            ('cause', 'all time', 'in window'),
            [(cause, count, self.in_window[cause]) for cause, count in self.all_time.items()],
        )


def measure_held(project: Project, window: Window) -> HeldFigures:
    """HELD POPULATION in the module docstring."""
    holders = {task.task_id for task, _value in project.metadata_of(FOLLOWUP_HOLDER_METADATA_KEY)}
    held = {
        task_id for task_id, depends_on in project.edges
        if depends_on in holders and task_id in project.tasks and project.tasks[task_id].status in ACTIVE
    }
    holds, undecodable = project.holds
    baseline = BASELINES.get(project.project_id)
    return HeldFigures(
        held_now=len(held),
        held_now_pending=sum(1 for task_id in held if project.tasks[task_id].status == TaskStatus.PENDING),
        baseline_backfill_held=baseline.backfill_held if baseline is not None else None,
        newly_held=sum(1 for hold in holds if window.holds(_parse_time(hold.held_at))),
        undecodable=undecodable,
    )


def measure_promotions(project: Project, window: Window) -> PromotionFigures:
    """PROMOTIONS BY CAUSE in the module docstring."""
    holds, _undecodable = project.holds
    promoted = [hold.promoted for hold in holds if hold.promoted is not None]
    return PromotionFigures(
        all_time={cause.value: sum(1 for record in promoted if record.by is cause) for cause in PromotionCause},
        in_window={
            cause.value: sum(1 for record in promoted if record.by is cause and window.holds(_parse_time(record.at)))
            for cause in PromotionCause
        },
    )


SMALL_MAX_LINES = 20
MEDIUM_MAX_LINES = 300
"""PRD1-G §2.3's calibration cuts on non-test lines: <= 20, 21-300, > 300."""

_BANDS: tuple[str, ...] = get_args(DeclaredScopeBand)
UNDECLARED = 'undeclared'
MODERATE = 'moderate'
UNSTAMPED = 'unstamped'
MODERATE_BY_FILES = f'moderate ({V1_NARROW_MAX_FILES + 1}-{V1_MODERATE_MAX_FILES} files)'
MODERATE_BY_TEXT = f'moderate (1-{V1_NARROW_MAX_FILES} files, text >= {V1_TEXT_CHARS_LIMIT})'


def confusion_rows() -> tuple[str, ...]:
    """The table's rows in order: DeclaredScopeBand's bands, moderate split, then undeclared and unstamped."""
    rows: list[str] = []
    for band in _BANDS:
        if band == MODERATE:
            rows += [MODERATE_BY_FILES, MODERATE_BY_TEXT]
        elif band != UNDECLARED:
            rows.append(band)
    return (*rows, UNDECLARED, UNSTAMPED)


def confusion_row(data: Mapping[str, object]) -> str | None:
    """The row a declared_scope_outcome event's data belongs to; None for a band outside the vocabulary."""
    band = data.get('band')
    if band is None:
        return UNSTAMPED
    if band == MODERATE:
        files = data.get('files_at_stamp')
        return MODERATE_BY_TEXT if isinstance(files, int) and files <= V1_NARROW_MAX_FILES else MODERATE_BY_FILES
    return band if isinstance(band, str) and band in _BANDS else None


@dataclass(frozen=True)
class ConfusionRow:
    row: str
    n: int
    le_20: int
    from_21_to_300: int
    over_300: int
    unmeasured: int
    median_nontest_lines: int | None


@dataclass(frozen=True)
class ConfusionFigures:
    rows: tuple[ConfusionRow, ...]
    unrecognised_band: int

    def markdown(self) -> list[str]:
        return [
            *markdown_table(
                ('declared', 'n', f'<= {SMALL_MAX_LINES}', f'{SMALL_MAX_LINES + 1}-{MEDIUM_MAX_LINES}',
                 f'> {MEDIUM_MAX_LINES}', 'unmeasured', 'median non-test lines'),
                [(row.row, row.n, row.le_20, row.from_21_to_300, row.over_300, row.unmeasured,
                  row.median_nontest_lines) for row in self.rows],
            ),
            '',
            f'Outcome events with an unrecognised band: {self.unrecognised_band}.',
        ]


def _confusion_row(name: str, lines: Sequence[int | None]) -> ConfusionRow:
    measured = [value for value in lines if value is not None]
    return ConfusionRow(
        row=name,
        n=len(lines),
        le_20=sum(1 for value in measured if value <= SMALL_MAX_LINES),
        from_21_to_300=sum(1 for value in measured if SMALL_MAX_LINES < value <= MEDIUM_MAX_LINES),
        over_300=sum(1 for value in measured if value > MEDIUM_MAX_LINES),
        unmeasured=len(lines) - len(measured),
        median_nontest_lines=quantile(measured, 0.5),
    )


def measure_confusion(project: Project, window: Window) -> ConfusionFigures:
    """DECLARED-SCOPE CONFUSION TABLE in the module docstring."""
    lines: dict[str, list[int | None]] = {name: [] for name in confusion_rows()}
    unrecognised = 0
    for row in project.events[EventType.declared_scope_outcome]:
        if not window.holds(_aware(row.timestamp)):
            continue
        name = confusion_row(row.data)
        if name is None:
            unrecognised += 1
            continue
        value = row.data.get('lines_nontest')
        lines[name].append(value if isinstance(value, int) and not isinstance(value, bool) else None)
    return ConfusionFigures(
        rows=tuple(_confusion_row(name, values) for name, values in lines.items()),
        unrecognised_band=unrecognised,
    )


@dataclass(frozen=True)
class CombineFigures:
    applied_combines: int
    refused_combines: int
    items_folded: int
    undecodable_lines: int

    def markdown(self) -> list[str]:
        return markdown_table(
            ('applied combines', 'refused combines', 'items folded', 'undecodable audit lines (file-wide)'),
            [(self.applied_combines, self.refused_combines, self.items_folded, self.undecodable_lines)],
        )


@dataclass(frozen=True)
class BatchFoldFigures:
    within_batch_combines: int
    within_batch_drops: int

    def markdown(self) -> list[str]:
        return markdown_table(
            ('within-batch combines', 'within-batch drops'),
            [(self.within_batch_combines, self.within_batch_drops)],
        )


def _is_combine(row: AuditRow) -> bool:
    """A row with no ``action`` predates the drop action and was a combine."""
    return row.data.get('action', 'combine') == 'combine'


def _is_applied_combine(row: AuditRow) -> bool:
    return _is_combine(row) and row.data.get('refused_reason') is None


def _item_count(value: object) -> int:
    return len(value) if isinstance(value, list) else 0


def _fold_rows(project: Project, window: Window) -> list[AuditRow]:
    """This project's combine-audit rows carrying the item fields, with ts in the window."""
    return [row for row in project.audit if 'items_before' in row.data and window.holds(row.at)]


def measure_combines(project: Project, window: Window) -> CombineFigures:
    """CURATOR COMBINES in the module docstring."""
    rows = _fold_rows(project, window)
    applied = [row for row in rows if _is_applied_combine(row)]
    return CombineFigures(
        applied_combines=len(applied),
        refused_combines=sum(1 for row in rows if _is_combine(row) and not _is_applied_combine(row)),
        items_folded=sum(
            _item_count(row.data.get('items_after')) - _item_count(row.data.get('items_before')) for row in applied
        ),
        undecodable_lines=project.audit_undecodable,
    )


def measure_batch_folds(project: Project, window: Window) -> BatchFoldFigures:
    """WITHIN-BATCH FOLDS in the module docstring."""
    rows = [row for row in _fold_rows(project, window) if row.data.get('batch_internal') is True]
    return BatchFoldFigures(
        within_batch_combines=sum(1 for row in rows if _is_applied_combine(row)),
        within_batch_drops=sum(1 for row in rows if row.data.get('action') == 'drop'),
    )


Figures = (
    BundleFigures | LandingFigures | HeldFigures | PromotionFigures | ConfusionFigures | CombineFigures
    | BatchFoldFigures
)


@dataclass(frozen=True)
class SeriesSpec:
    title: str
    producer: Producer
    measure: Callable[[Project, Window], Figures]


@dataclass(frozen=True)
class Series:
    title: str
    producer: Producer
    producer_records: int
    figures: Figures | None
    """None exactly when the producer has not written."""

    @property
    def state(self) -> SeriesState:
        return SeriesState.MEASURED if self.figures is not None else SeriesState.PRODUCER_NOT_WRITTEN


SERIES: Mapping[str, SeriesSpec] = {
    'bundles': SeriesSpec('Bundles filed', Producer.FOLLOWUP_ITEMS, measure_bundles),
    'landings': SeriesSpec('Landings and verifies', Producer.MERGE_FINALIZED_EVENTS, measure_landings),
    'held': SeriesSpec('Held population', Producer.FOLLOWUP_HOLD_RECORDS, measure_held),
    'promotions': SeriesSpec('Promotions by cause', Producer.FOLLOWUP_HOLD_PROMOTIONS, measure_promotions),
    'confusion': SeriesSpec(
        'Declared-scope confusion table', Producer.DECLARED_SCOPE_OUTCOME_EVENTS, measure_confusion,
    ),
    'combines': SeriesSpec('Curator combines', Producer.COMBINE_ITEM_FIELDS, measure_combines),
    'batch_folds': SeriesSpec('Within-batch folds', Producer.BATCH_INTERNAL_FOLDS, measure_batch_folds),
}


@dataclass(frozen=True)
class ProjectReport:
    project_id: str
    root: Path
    census: Mapping[Producer, int]
    undecodable_metadata: int
    series: Mapping[str, Series]


def project_report(project: Project, window: Window) -> ProjectReport:
    census = producer_census(project)
    series = {
        name: Series(
            title=spec.title,
            producer=spec.producer,
            producer_records=census[spec.producer],
            figures=spec.measure(project, window) if census[spec.producer] > 0 else None,
        )
        for name, spec in SERIES.items()
    }
    return ProjectReport(
        project_id=project.project_id,
        root=project.root,
        census=census,
        undecodable_metadata=project.undecodable_metadata,
        series=series,
    )


# --- rendering -------------------------------------------------------------------


def _not_written(series: Series) -> list[str]:
    spec = PRODUCERS[series.producer]
    return [
        f'**producer has not written**: no {spec.writes} exist in this project\'s stores, '
        'so this series is not a measured zero.'
    ]


def render_text(window: Window, reports: Sequence[ProjectReport]) -> str:
    lines = [
        '# Follow-up filing shape report',
        '',
        f'Window: `{window.since.isoformat()}` to `{window.until.isoformat()}` (since inclusive, until exclusive).',
        '',
    ]
    for report in reports:
        lines += [
            f'## {report.project_id}',
            '',
            f'Root: `{report.root}`',
            '',
            '### Producer census',
            '',
            '| producer | leaf | writes | records (all time) |',
            '|---|---|---|---|',
        ]
        lines += [
            f'| {producer.value} | {PRODUCERS[producer].leaf} | {PRODUCERS[producer].writes} | {count} |'
            for producer, count in report.census.items()
        ]
        lines += ['', f'Tasks with undecodable metadata: {report.undecodable_metadata}', '']
        for series in report.series.values():
            lines += [
                f'### {series.title}',
                '',
                f'Producer: {series.producer.value} ({PRODUCERS[series.producer].leaf}), '
                f'{series.producer_records} records all time.',
                '',
                *(series.figures.markdown() if series.figures is not None else _not_written(series)),
                '',
            ]
    return '\n'.join(lines) + '\n'


def _series_json(series: Series) -> dict[str, object]:
    return {
        'title': series.title,
        'producer': series.producer.value,
        'state': series.state.value,
        'producer_records': series.producer_records,
        'figures': asdict(series.figures) if series.figures is not None else None,
    }


def render_json(window: Window, reports: Sequence[ProjectReport]) -> str:
    payload = {
        'since': window.since.isoformat(),
        'until': window.until.isoformat(),
        'projects': {
            report.project_id: {
                'root': str(report.root),
                'producers': {
                    producer.value: {
                        'leaf': PRODUCERS[producer].leaf,
                        'writes': PRODUCERS[producer].writes,
                        'producer_records': count,
                    }
                    for producer, count in report.census.items()
                },
                'undecodable_metadata': report.undecodable_metadata,
                'series': {name: _series_json(series) for name, series in report.series.items()},
            }
            for report in reports
        },
    }
    return json.dumps(payload, indent=2) + '\n'


# --- CLI -------------------------------------------------------------------------


def _aware_iso(value: str) -> datetime:
    try:
        parsed = datetime.fromisoformat(value)
    except ValueError as exc:
        raise argparse.ArgumentTypeError(f'not an ISO 8601 timestamp: {value!r}') from exc
    if parsed.utcoffset() is None:
        raise argparse.ArgumentTypeError(f'must carry a UTC offset (timezone-aware): {value!r}')
    return parsed


def _parse_arguments(argv: Sequence[str] | None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(prog=_PROG, description=__doc__.splitlines()[0] if __doc__ else None)
    parser.add_argument(
        '--project-root', type=Path, action='append', default=None,
        help='a project root (repeatable; default DASHBOARD_KNOWN_PROJECT_ROOTS, else the main checkout)',
    )
    window = parser.add_mutually_exclusive_group()
    window.add_argument('--since', type=_aware_iso, help='window start, timezone-aware ISO 8601')
    window.add_argument(
        '--days', type=float, default=_DEFAULT_DAYS, help='window length ending at --until (default 14)',
    )
    parser.add_argument('--until', type=_aware_iso, help='window end, timezone-aware ISO 8601 (default now)')
    parser.add_argument(
        '--combine-audit', type=Path, default=None,
        help='the combine-audit JSONL (default <main checkout>/data/combine_audit.jsonl)',
    )
    parser.add_argument('--json', action='store_true', help='print the report as JSON')
    return parser.parse_args(argv)


def _fail(message: str) -> int:
    print(f'{_PROG}: {message}', file=sys.stderr)
    return 2


def _utc_now() -> datetime:
    return datetime.now(UTC)


def main(argv: Sequence[str] | None = None, *, now: Callable[[], datetime] = _utc_now) -> int:
    """Print the report; *now* is the clock the window's default --until reads."""
    args = _parse_arguments(argv)
    until: datetime = args.until or now()
    since: datetime = args.since or until - timedelta(days=args.days)
    if since >= until:
        return _fail(f'the window is empty: --since {since.isoformat()} is not before --until {until.isoformat()}')
    try:
        roots = list(args.project_root or known_project_roots() or [default_project_root()])
        audit_path = args.combine_audit or default_project_root() / 'data' / 'combine_audit.jsonl'
        project_ids = [project_id_for_root(root) for root in roots]
    except (CheckoutRootError, ValueError) as exc:
        return _fail(f'no project root resolves: {exc}')
    try:
        audit = read_combine_audit(audit_path)
        projects = [load_project(root, project_id, audit) for root, project_id in zip(roots, project_ids, strict=True)]
    except StoreUnreadable as exc:
        return _fail(str(exc))
    window = Window(since=since, until=until)
    reports = [project_report(project, window) for project in projects]
    sys.stdout.write(render_json(window, reports) if args.json else render_text(window, reports))
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
