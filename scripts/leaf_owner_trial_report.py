#!/usr/bin/env python3
"""Read out the leaf-owner trial (ruling D10): per-arm metrics and the pre-registered kill rule.

The trial and every number this script computes are pre-registered in
docs/leaf-owner-trial.md; that document, not this docstring, is the contract.

STRICTLY READ-ONLY. runs.db is opened through ``audit_model_admission.connect_ro``
(a ``mode=ro`` URI), and the only git call is ``git diff --name-only`` per landed
merge. Safe against a live store while the orchestrator runs.

Population, by intention to treat: a task is in the trial when its FIRST
``execution_path_selected`` event carries a non-null ``trial_arm`` and falls at
or after ``--since``. That first event fixes the task's arm, its assignment
time and its declared footprint; a later re-dispatch moves none of them. Every
other metric reads only rows at or after the assignment time.
"""
from __future__ import annotations

import argparse
import json
import sqlite3
import statistics
import subprocess
import sys
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import asdict, dataclass
from datetime import UTC, datetime, timedelta
from enum import StrEnum
from fractions import Fraction
from pathlib import Path
from types import MappingProxyType
from typing import Any, Final

import _checkout as _checkout
from audit_model_admission import (
    EventRow,
    connect_ro,
    default_runs_db,
    iso,
    load_events,
    markdown_table,
    parse_moment,
)
from orchestrator.workflow_types import WorkflowOutcome
from shared.cli_result import CliSubtype
from shared.execution_path import ExecutionPath
from shared.invocation_attempts import returned_attempt_sql_sync
from shared.merge_state import MergeState
from shared.project_layout import default_project_root
from shared.run_events import EventType

# Pre-registered in docs/leaf-owner-trial.md. Change them only by amending that
# document first, dated: a threshold moved after the data is in is not a test.
TRIAL_SAMPLE_SIZE: Final = 40
TRIAL_WINDOW: Final = timedelta(weeks=3)
YIELD_KILL_MARGIN_PP: Final = 10
REVIEW_ISSUES_KILL_MARGIN_PP: Final = 10

# A task_results outcome that ends the task's trial lifetime.
TERMINAL_OUTCOMES: Final = frozenset({
    WorkflowOutcome.DONE.value,
    WorkflowOutcome.BLOCKED.value,
    WorkflowOutcome.ESCALATED.value,
    WorkflowOutcome.CANCELLED.value,
})

# The CLI subtypes that mean a turn or budget ceiling ended the session. The
# invocations.capped column is NOT read: it is also set for an account usage
# cap (shared.cost_store.CapReason.ACCOUNT), while the invocation_end subtype is
# the session's own record of which ceiling ended it.
CAP_KILL_SUBTYPES: Final = frozenset({
    CliSubtype.ERROR_MAX_TURNS.value,
    CliSubtype.ERROR_MAX_BUDGET_USD.value,
})

REVIEW_ISSUES_CATEGORY: Final = 'review_issues'

# Selections load from here, not from --since: a task's FIRST selection may
# predate --since, and that keeps it out of the population. Every other read is
# bounded by --since, because each metric reads only rows at or after its task's
# assignment, and no assignment in the population precedes --since.
_ALL_TIME: Final = datetime(1970, 1, 1, tzinfo=UTC)


class TrialVerdict(StrEnum):
    NO_KILL = 'no_kill'
    KILL = 'kill'
    INSUFFICIENT = 'insufficient'


# --verdict exit codes, one per verdict.
VERDICT_EXIT_CODES: Final = MappingProxyType({
    TrialVerdict.NO_KILL: 0,
    TrialVerdict.KILL: 1,
    TrialVerdict.INSUFFICIENT: 2,
})


@dataclass(frozen=True)
class TaskTrialRecord:
    """One trial task's metrics; a None means the store cannot say."""

    task_id: str
    arm: ExecutionPath
    assigned_at: str
    declared_files: tuple[str, ...]
    invocations: int
    cost_usd: float
    verify_attempts: int
    review_issues: bool
    first_enqueue_landed: bool | None
    dispatch_to_done_secs: float | None
    cap_kills: int
    terminal_outcome: str | None
    landing_merge_sha: str | None
    touched_files: tuple[str, ...] | None
    undeclared_files: tuple[str, ...] | None
    widened: bool | None

    @property
    def has_outcome(self) -> bool:
        """True once the task has a merge outcome or a terminal task result."""
        return self.first_enqueue_landed is not None or self.terminal_outcome is not None


@dataclass(frozen=True)
class ArmSummary:
    """Sums and counts over one arm's records."""

    arm: ExecutionPath
    tasks: int
    first_enqueue_landed: int
    review_issues: int
    invocations: int
    cost_usd: float
    verify_attempts: int
    cap_kills: int
    widened: int
    footprint_known: int
    median_dispatch_to_done_secs: float | None

    @property
    def first_enqueue_yield(self) -> Fraction | None:
        """Tasks whose first merge enqueue landed, over all tasks: no enqueue counts as no landing."""
        return Fraction(self.first_enqueue_landed, self.tasks) if self.tasks else None

    @property
    def review_issues_rate(self) -> Fraction | None:
        return Fraction(self.review_issues, self.tasks) if self.tasks else None


# --- loading ----------------------------------------------------------------


def _by_task(rows: Iterable[EventRow]) -> dict[str, list[EventRow]]:
    grouped: dict[str, list[EventRow]] = {}
    for row in rows:
        if row.task_id is not None:
            grouped.setdefault(row.task_id, []).append(row)
    return grouped


def _parse_instant(text: str) -> datetime:
    parsed = datetime.fromisoformat(text)
    return parsed.replace(tzinfo=UTC) if parsed.tzinfo is None else parsed


def _touched_files(repo: Path, merge_sha: str) -> tuple[str, ...] | None:
    """The files *merge_sha* changed against its first parent, or None when git cannot say."""
    completed = subprocess.run(
        ['git', '-C', str(repo), 'diff', '--name-only', f'{merge_sha}^1', merge_sha],
        capture_output=True, text=True, timeout=60, check=False,
    )
    if completed.returncode != 0:
        return None
    return tuple(sorted(line for line in completed.stdout.splitlines() if line))


def _invocation_totals(
    conn: sqlite3.Connection, since: datetime,
) -> dict[str, list[tuple[str, float, bool]]]:
    """Per task: (started_at, cost_usd, is the returned attempt) for every attempt."""
    returned = returned_attempt_sql_sync(conn)
    grouped: dict[str, list[tuple[str, float, bool]]] = {}
    for task_id, started_at, cost_usd, is_returned in conn.execute(
        f'SELECT task_id, started_at, cost_usd, {returned} FROM invocations '
        'WHERE task_id IS NOT NULL AND started_at >= ? ORDER BY started_at, id',
        (iso(since),),
    ):
        grouped.setdefault(str(task_id), []).append(
            (started_at, float(cost_usd or 0.0), bool(is_returned)),
        )
    return grouped


def _task_results(conn: sqlite3.Connection) -> dict[str, list[tuple[str, str, int]]]:
    """Per task: (outcome, completed_at, verify_attempts) for each run's row, by completion."""
    grouped: dict[str, list[tuple[str, str, int]]] = {}
    for task_id, outcome, completed_at, verify_attempts in conn.execute(
        'SELECT task_id, outcome, completed_at, verify_attempts FROM task_results '
        "WHERE completed_at IS NOT NULL AND completed_at != '' ORDER BY completed_at",
    ):
        grouped.setdefault(str(task_id), []).append(
            (outcome, completed_at, int(verify_attempts or 0)),
        )
    return grouped


def load_trial_records(conn: sqlite3.Connection, repo: Path, since: datetime) -> tuple[TaskTrialRecord, ...]:
    """Every trial task first assigned at or after *since*, in assignment order."""
    selections = _by_task(load_events(conn, EventType.execution_path_selected.value, _ALL_TIME))
    merges = _by_task(load_events(conn, EventType.merge_finalized.value, since))
    escalations = _by_task(load_events(conn, EventType.escalation_created.value, since))
    ends = _by_task(load_events(conn, EventType.invocation_end.value, since))
    invocations = _invocation_totals(conn, since)
    results = _task_results(conn)

    records = []
    for task_id, rows in selections.items():
        first = rows[0]
        arm = _arm_of(first.payload)
        if arm is None or _parse_instant(first.timestamp) < since:
            continue
        assigned_at = first.timestamp
        start = _parse_instant(assigned_at)
        declared = tuple(str(f) for f in first.payload.get('declared_files') or ())

        task_merges = _events_from(merges.get(task_id, ()), start)
        task_invocations = [i for i in invocations.get(task_id, ()) if _parse_instant(i[0]) >= start]
        task_results = [r for r in results.get(task_id, ()) if _parse_instant(r[1]) >= start]

        first_enqueue_landed = (
            task_merges[0].payload.get('state') == MergeState.done.value if task_merges else None
        )
        landing = next(
            (r for r in task_merges if r.payload.get('state') == MergeState.done.value), None,
        )
        landing_sha = landing.payload.get('merge_sha') if landing is not None else None
        touched = _touched_files(repo, landing_sha) if isinstance(landing_sha, str) else None
        undeclared = (
            None if touched is None
            else tuple(sorted(set(touched) - set(declared)))
        )
        done_at = next(
            (r[1] for r in task_results if r[0] == WorkflowOutcome.DONE.value), None,
        )
        terminal = [r[0] for r in task_results if r[0] in TERMINAL_OUTCOMES]

        records.append(TaskTrialRecord(
            task_id=task_id,
            arm=arm,
            assigned_at=assigned_at,
            declared_files=declared,
            invocations=sum(1 for i in task_invocations if i[2]),
            cost_usd=sum(i[1] for i in task_invocations),
            verify_attempts=sum(r[2] for r in task_results),
            review_issues=any(
                r.payload.get('category') == REVIEW_ISSUES_CATEGORY
                for r in _events_from(escalations.get(task_id, ()), start)
            ),
            first_enqueue_landed=first_enqueue_landed,
            dispatch_to_done_secs=(
                None if done_at is None
                else (_parse_instant(done_at) - _parse_instant(assigned_at)).total_seconds()
            ),
            cap_kills=sum(
                1 for r in _events_from(ends.get(task_id, ()), start)
                if r.payload.get('subtype') in CAP_KILL_SUBTYPES
            ),
            terminal_outcome=terminal[-1] if terminal else None,
            landing_merge_sha=landing_sha if isinstance(landing_sha, str) else None,
            touched_files=touched,
            undeclared_files=undeclared,
            widened=None if undeclared is None else bool(undeclared),
        ))
    return tuple(sorted(records, key=lambda r: (_parse_instant(r.assigned_at), r.task_id)))


def _events_from(rows: Iterable[EventRow], start: datetime) -> list[EventRow]:
    """The rows stamped at or after *start*, in their stored order."""
    return [row for row in rows if _parse_instant(row.timestamp) >= start]


def _arm_of(payload: Mapping[str, Any]) -> ExecutionPath | None:
    raw = payload.get('trial_arm')
    if not isinstance(raw, str):
        return None
    try:
        return ExecutionPath(raw)
    except ValueError:
        return None


# --- analysis ---------------------------------------------------------------


def trial_sample(records: Sequence[TaskTrialRecord]) -> tuple[TaskTrialRecord, ...]:
    """The first TRIAL_SAMPLE_SIZE records by assignment time, with an outcome or not; fewer while short.

    Membership depends on assignment alone, so it never changes between
    readouts, and a slow task still in flight is never displaced by a later
    one that finished faster.
    """
    ordered = sorted(records, key=lambda r: (_parse_instant(r.assigned_at), r.task_id))
    return tuple(ordered[:TRIAL_SAMPLE_SIZE])


def trial_window_closed(since: datetime, as_of: datetime) -> bool:
    """True once *as_of* is TRIAL_WINDOW or more after the enablement instant *since*."""
    return as_of >= since + TRIAL_WINDOW


def summarize(records: Iterable[TaskTrialRecord]) -> dict[ExecutionPath, ArmSummary]:
    """One ArmSummary per arm present in *records*."""
    by_arm: dict[ExecutionPath, list[TaskTrialRecord]] = {}
    for record in records:
        by_arm.setdefault(record.arm, []).append(record)
    summaries = {}
    for arm, rows in by_arm.items():
        walls = [r.dispatch_to_done_secs for r in rows if r.dispatch_to_done_secs is not None]
        summaries[arm] = ArmSummary(
            arm=arm,
            tasks=len(rows),
            first_enqueue_landed=sum(1 for r in rows if r.first_enqueue_landed is True),
            review_issues=sum(1 for r in rows if r.review_issues),
            invocations=sum(r.invocations for r in rows),
            cost_usd=sum(r.cost_usd for r in rows),
            verify_attempts=sum(r.verify_attempts for r in rows),
            cap_kills=sum(r.cap_kills for r in rows),
            widened=sum(1 for r in rows if r.widened is True),
            footprint_known=sum(1 for r in rows if r.widened is not None),
            median_dispatch_to_done_secs=statistics.median(walls) if walls else None,
        )
    return summaries


def compare_arms(summaries: Mapping[ExecutionPath, ArmSummary]) -> TrialVerdict:
    """The kill rule's two margins, the leaf-owner arm against the pipeline, in exact fractions."""
    leaf = summaries.get(ExecutionPath.LEAF_OWNER)
    pipeline = summaries.get(ExecutionPath.PIPELINE)
    if leaf is None or pipeline is None or not leaf.tasks or not pipeline.tasks:
        return TrialVerdict.INSUFFICIENT
    yield_gap_pp = (_rate(pipeline.first_enqueue_yield) - _rate(leaf.first_enqueue_yield)) * 100
    review_gap_pp = (_rate(leaf.review_issues_rate) - _rate(pipeline.review_issues_rate)) * 100
    if yield_gap_pp >= YIELD_KILL_MARGIN_PP or review_gap_pp >= REVIEW_ISSUES_KILL_MARGIN_PP:
        return TrialVerdict.KILL
    return TrialVerdict.NO_KILL


def _rate(value: Fraction | None) -> Fraction:
    if value is None:
        raise ValueError('an arm with no tasks has no rate')
    return value


def evaluate_kill_rule(records: Sequence[TaskTrialRecord], *, window_closed: bool) -> TrialVerdict:
    """:func:`compare_arms` over the sample once it is full and settled, else INSUFFICIENT.

    The sample is settled when every sampled task has an outcome, or when the
    window has closed. A straggler, a sampled task without an outcome at the
    close, then counts as a first enqueue that did not land, with the
    ``review_issues`` escalations it has so far.
    """
    sample = trial_sample(records)
    if len(sample) < TRIAL_SAMPLE_SIZE:
        return TrialVerdict.INSUFFICIENT
    if not window_closed and not all(r.has_outcome for r in sample):
        return TrialVerdict.INSUFFICIENT
    return compare_arms(summarize(sample))


# --- rendering --------------------------------------------------------------


@dataclass(frozen=True)
class TrialReport:
    since: datetime
    as_of: datetime
    window_closed: bool
    records: tuple[TaskTrialRecord, ...]
    sample: tuple[TaskTrialRecord, ...]
    summaries: dict[ExecutionPath, ArmSummary]
    verdict: TrialVerdict

    @property
    def sampled_with_outcome(self) -> int:
        return sum(1 for r in self.sample if r.has_outcome)


def build_report(records: Sequence[TaskTrialRecord], since: datetime, as_of: datetime) -> TrialReport:
    """The readout of *records* for a trial enabled at *since*, as it stands at *as_of*."""
    sample = trial_sample(records)
    window_closed = trial_window_closed(since, as_of)
    return TrialReport(
        since=since,
        as_of=as_of,
        window_closed=window_closed,
        records=tuple(records),
        sample=sample,
        summaries=summarize(sample),
        verdict=evaluate_kill_rule(records, window_closed=window_closed),
    )


def _float(value: Fraction | None) -> float | None:
    return None if value is None else float(value)


def _arm_json(summary: ArmSummary) -> dict[str, Any]:
    tasks = summary.tasks
    return {
        **{k: v for k, v in asdict(summary).items() if k != 'arm'},
        'first_enqueue_yield': _float(summary.first_enqueue_yield),
        'review_issues_rate': _float(summary.review_issues_rate),
        'invocations_per_task': summary.invocations / tasks if tasks else None,
        'verify_attempts_per_task': summary.verify_attempts / tasks if tasks else None,
        'cost_usd_per_task': summary.cost_usd / tasks if tasks else None,
    }


def _task_json(record: TaskTrialRecord, in_sample: bool) -> dict[str, Any]:
    row: dict[str, Any] = {**asdict(record), 'arm': record.arm.value, 'in_sample': in_sample}
    for key in ('declared_files', 'touched_files', 'undeclared_files'):
        if row[key] is not None:
            row[key] = list(row[key])
    return row


def render_json(result: TrialReport) -> str:
    sampled = {r.task_id for r in result.sample}
    return json.dumps({
        'since': result.since.isoformat(),
        'as_of': result.as_of.isoformat(),
        'window_closes_at': (result.since + TRIAL_WINDOW).isoformat(),
        'window_closed': result.window_closed,
        'sample_size': TRIAL_SAMPLE_SIZE,
        'sampled': len(result.sample),
        'sampled_with_outcome': result.sampled_with_outcome,
        'yield_kill_margin_pp': YIELD_KILL_MARGIN_PP,
        'review_issues_kill_margin_pp': REVIEW_ISSUES_KILL_MARGIN_PP,
        'verdict': result.verdict.value,
        'arms': {arm.value: _arm_json(s) for arm, s in sorted(result.summaries.items())},
        'tasks': [_task_json(r, r.task_id in sampled) for r in result.records],
    }, indent=2)


def _pct(value: Fraction | float | None) -> str:
    return '-' if value is None else f'{float(value) * 100:.1f}%'


def _num(value: float | None, digits: int = 2) -> str:
    return '-' if value is None else f'{value:.{digits}f}'


def render_markdown(result: TrialReport) -> str:
    sampled = {r.task_id for r in result.sample}
    lines = [
        f'# Leaf-owner trial since {result.since.isoformat()}',
        '',
        f'Verdict: **{result.verdict.value}** as of {result.as_of.isoformat()}, over '
        f'{len(result.sample)} of {TRIAL_SAMPLE_SIZE} sampled tasks, '
        f'{result.sampled_with_outcome} with an outcome (kill margins: first-enqueue yield '
        f'{YIELD_KILL_MARGIN_PP} pp, review_issues rate {REVIEW_ISSUES_KILL_MARGIN_PP} pp).',
        '',
        f'The three-week window {"closed" if result.window_closed else "closes"} at '
        f'{(result.since + TRIAL_WINDOW).isoformat()}.',
        '',
        '## Arms (over the sample)',
        '',
    ]
    arm_rows = []
    for arm, s in sorted(result.summaries.items()):
        arm_json = _arm_json(s)
        arm_rows.append((
            arm.value, s.tasks, _pct(s.first_enqueue_yield), _pct(s.review_issues_rate),
            _num(arm_json['invocations_per_task']), _num(arm_json['verify_attempts_per_task']),
            _num(arm_json['cost_usd_per_task']), s.cap_kills,
            f'{s.widened}/{s.footprint_known}',
            _num(None if s.median_dispatch_to_done_secs is None
                 else s.median_dispatch_to_done_secs / 3600),
        ))
    lines += markdown_table(
        ('arm', 'tasks', 'first-enqueue yield', 'review_issues', 'invocations/task',
         'verify attempts/task', 'cost/task USD', 'cap kills', 'widened/known',
         'median dispatch-to-done h'),
        arm_rows,
    )
    lines += ['', '## Tasks', '']
    lines += markdown_table(
        ('task', 'arm', 'assigned', 'in sample', 'first enqueue landed', 'review_issues',
         'invocations', 'cost USD', 'verify attempts', 'cap kills', 'outcome', 'undeclared'),
        [
            (r.task_id, r.arm.value, r.assigned_at, r.task_id in sampled,
             '-' if r.first_enqueue_landed is None else r.first_enqueue_landed,
             r.review_issues, r.invocations, _num(r.cost_usd), r.verify_attempts, r.cap_kills,
             r.terminal_outcome or '-',
             '-' if r.undeclared_files is None else ', '.join(r.undeclared_files) or 'none')
            for r in result.records
        ],
    )
    return '\n'.join(lines)


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description='Read out the leaf-owner trial (docs/leaf-owner-trial.md). Strictly read-only.',
    )
    parser.add_argument('--runs-db', default=None, type=Path,
                        help="(default: the main checkout's runs.db)")
    parser.add_argument('--repo', default=None, type=Path,
                        help='git checkout the merges landed in (default: the project root)')
    parser.add_argument('--since', required=True, type=parse_moment,
                        help='ISO-8601 instant the trial was enabled')
    parser.add_argument('--as-of', default=None, type=parse_moment,
                        help='ISO-8601 instant of the readout, which decides whether the '
                             'three-week window has closed (default: now)')
    parser.add_argument('--format', default='markdown', choices=('markdown', 'json'))
    parser.add_argument('--verdict', action='store_true',
                        help='exit 0 for no_kill, 1 for kill, 2 for insufficient')
    args = parser.parse_args(argv)

    conn = connect_ro(args.runs_db if args.runs_db is not None else default_runs_db())
    try:
        records = load_trial_records(
            conn, args.repo if args.repo is not None else default_project_root(), args.since,
        )
    finally:
        conn.close()

    result = build_report(
        records, args.since, args.as_of if args.as_of is not None else datetime.now(UTC),
    )
    print(render_json(result) if args.format == 'json' else render_markdown(result))
    return VERDICT_EXIT_CODES[result.verdict] if args.verdict else 0


if __name__ == '__main__':
    sys.exit(main())
