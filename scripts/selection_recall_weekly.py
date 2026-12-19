"""The weekly task-role change-recall report: what the task-role verify's test selection skipped, and what that cost.

Every task-role ``workflow_verify`` row carries a ``selection`` block
(orchestrator/src/orchestrator/verify_selection.py::TaskSelectionRecord), and
every merge-gate red node is a ``flake_occurrence`` row. One pass per project
attributes each red node to the task-role verify before it
(orchestrator/src/orchestrator/red_node_attribution.py), upserts those rows, and
renders one markdown report. It covers the task role only: the merge role's
per-file readout is plans/rotating-merge-test-schedule-prd.md's.

Every history field keys on the test FILE, never the test id: a red node's
module-relative test id resolves to the one repo file it can name.

The metrics, over the window:

- skip share by runtime: Σ seconds of the files a task-role verify skipped / Σ
  seconds of every priced file, over every (verify, priced file) pair. A file's
  seconds are the sum of its test functions' median junit seconds in the
  retained verify archive, the pricing of scripts/cost_class_baseline.py.
  CPU saved is the numerator. The skipped seconds split by skip reason. A
  file a verify ran only partly (its leg listed some of its tests) prices as
  run, so this share understates what a partial narrowing skipped.
- diff cause of a red node: runner when a verify_host_skew row names its runner
  within RUNNER_FAULT_WINDOW; else main_side when a merge_attempt
  main_health_red row on its task falls within [-MAIN_SIDE_BEFORE,
  +MAIN_SIDE_AFTER] of it; else det for fails_in_isolation and flaky for
  passes_in_isolation. An unconfirmable red has no cause and enters no metric
  but its own excluded count (R1 §3.4: unlabelled, never a label).
- escape: a red node whose test the task-role verify before it did not run:
  its file was skipped, or ran only partly without that test
  (orchestrator/src/orchestrator/verify_selection.py::node_selection_of).
  Counted per diff cause and per 100 landings (merge_attempt outcome 'done').
  A red with no prior task verify, or whose file is unresolved, is
  unattributable and counts only as such.
- extra lane verifies: the distinct merges with a det escape, each a merge
  verify the task role could have spared.
- change recall: (task-role red verifies + det-red merge verifies with no
  det escape) / (task-role red verifies + every det-red merge verify).
  A det red whose test the task role ran was not catchable earlier, since the
  task tree lacked the defect, so it counts as caught on time. A task-role red
  verify is a distinct task-stage run with a failing or erroring execution in
  the per-test outcome store
  (orchestrator/src/orchestrator/verify_outcome_store.py::non_passing), counted
  per run, since a red task verify writes no workflow_verify row. That term is
  not filtered by cause, and a task that iterates red counts once per red run,
  so it can dominate the ratio whatever the selector skips. A project without
  that store has no task-role red count and no change recall.
- merge-side recall: det-red merge verifies with no det escape / every det-red
  merge verify, change recall without its task-role term: the pure
  selection-miss signal, reported with or without an outcome store.
- registry drift: the distinct det-escape files that carried no whole-tree
  guard marker at their merge sha, the selection gap the guard registry did not
  cover. A guard member is never narrowed out inside its own module, so this
  differs from the distinct det-escape files only when a guard member escaped
  through a leg that did not run.
"""
from __future__ import annotations

import argparse
import functools
import json
import sqlite3
import subprocess
import sys
from collections import defaultdict
from collections.abc import Callable, Mapping, Sequence
from contextlib import closing
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import _checkout as _checkout
import _repo_root as _repo_root
from orchestrator.event_store import EventType
from orchestrator.flake_ledger import FlakeCallSite, FlakeOccurrenceRow, read_occurrences
from orchestrator.red_node_attribution import (
    DiffCause,
    PrevRoleSelection,
    RedNodeAttribution,
    attribute_red_node,
    record_attributions,
)
from orchestrator.verify_outcome_store import Stage, non_passing
from orchestrator.verify_selection import SelectionReason, TaskSelectionRecord, selection_of
from shared.project_layout import runs_db, verify_outcomes_db
from shared.whole_tree_guard_family import is_whole_tree_guard_module
from suite_census_evidence import PytestFunction, archived_junit_evidence, verify_modules
from suite_census_outcomes import census_outcomes

MAIN_SIDE_BEFORE = timedelta(minutes=10)
MAIN_SIDE_AFTER = timedelta(hours=6)
RUNNER_FAULT_WINDOW = timedelta(hours=1)


@dataclass(frozen=True)
class MainHealthRed:
    """A bare-main probe that found main red while merging *task_id*."""

    task_id: str
    at: datetime


@dataclass(frozen=True)
class HostSkew:
    """A verify host reported unfit to run a verify."""

    host: str
    at: datetime


@dataclass(frozen=True)
class WeeklyMetrics:
    verifies: int
    landings: int
    task_role_reds: int | None
    skip_share_by_runtime: float | None
    cpu_saved_s: float | None
    seconds_by_reason: Mapping[SelectionReason, float]
    escapes_by_cause: Mapping[DiffCause, int]
    escapes_per_100_landings: Mapping[DiffCause, float | None]
    extra_lane_verifies: int
    change_recall: float | None
    merge_side_recall: float | None
    registry_drift: int
    excluded_unconfirmable: int
    unattributable: int


def resolve_test_file(test_id: str, prefixes: Sequence[str], exists: Callable[[str], bool]) -> str | None:
    """The one existing repo file *test_id* names, as given or under a verify module prefix; None unless exactly one."""
    file = test_id.partition('::')[0]
    candidates = dict.fromkeys((file, *(f'{prefix}/{file}' for prefix in prefixes if prefix)))
    found = [candidate for candidate in candidates if exists(candidate)]
    return found[0] if len(found) == 1 else None


def cause_facts(
    occurrence: FlakeOccurrenceRow, main_health: Sequence[MainHealthRed], host_skews: Sequence[HostSkew],
) -> tuple[bool, bool]:
    """(main_side, runner_fault) for *occurrence*, by the windows the module docstring defines."""
    at = datetime.fromisoformat(occurrence.observed_at)
    main_side = any(
        red.task_id == occurrence.task_id and at - MAIN_SIDE_BEFORE <= red.at <= at + MAIN_SIDE_AFTER
        for red in main_health
    )
    runner_fault = any(
        skew.host == occurrence.runner and abs(skew.at - at) <= RUNNER_FAULT_WINDOW for skew in host_skews
    )
    return main_side, runner_fault


def weekly_metrics(
    *,
    verifies: Sequence[TaskSelectionRecord],
    runtimes: Mapping[str, float],
    attributions: Sequence[RedNodeAttribution],
    landings: int,
    task_role_reds: int | None,
    guard_member: Callable[[str | None, str], bool],
) -> WeeklyMetrics:
    """The window's metrics, as the module docstring defines them."""
    priced_s, skipped_s, by_reason = _skipped_runtime(verifies, runtimes)
    labelled = [row for row in attributions if row.diff_caused is not None]
    attributed = [row for row in labelled if row.skipped_at_prev_role is not None]
    escapes = [row for row in attributed if row.skipped_at_prev_role]
    det_escapes = [row for row in escapes if row.diff_caused is DiffCause.DET]
    escapes_by_cause = {cause: sum(row.diff_caused is cause for row in escapes) for cause in DiffCause}
    caught, det_red_merges = _det_red_merges([row for row in attributed if row.diff_caused is DiffCause.DET])
    return WeeklyMetrics(
        verifies=len(verifies),
        landings=landings,
        task_role_reds=task_role_reds,
        skip_share_by_runtime=_ratio(skipped_s, priced_s),
        cpu_saved_s=skipped_s if priced_s else None,
        seconds_by_reason=by_reason,
        escapes_by_cause=escapes_by_cause,
        escapes_per_100_landings={
            cause: None if landings == 0 else 100 * count / landings for cause, count in escapes_by_cause.items()
        },
        extra_lane_verifies=len({row.merge_sha for row in det_escapes}),
        change_recall=None if task_role_reds is None else _ratio(
            task_role_reds + caught, task_role_reds + det_red_merges,
        ),
        merge_side_recall=_ratio(caught, det_red_merges),
        registry_drift=len({
            row.test_file for row in det_escapes
            if row.test_file is not None and not guard_member(row.merge_sha, row.test_file)
        }),
        excluded_unconfirmable=len(attributions) - len(labelled),
        unattributable=len(labelled) - len(attributed),
    )


def _skipped_runtime(
    verifies: Sequence[TaskSelectionRecord], runtimes: Mapping[str, float],
) -> tuple[float, float, dict[SelectionReason, float]]:
    priced = skipped = 0.0
    by_reason: dict[SelectionReason, float] = {}
    for record in verifies:
        for path, seconds in runtimes.items():
            selection = selection_of(record, path)
            priced += seconds
            if not selection.selected and selection.reason is not None:
                skipped += seconds
                by_reason[selection.reason] = by_reason.get(selection.reason, 0.0) + seconds
    return priced, skipped, by_reason


def _det_red_merges(det_reds: Sequence[RedNodeAttribution]) -> tuple[int, int]:
    """(det-red merges with no det escape, every det-red merge) among *det_reds*."""
    missed = {row.merge_sha for row in det_reds if row.skipped_at_prev_role}
    merges = {row.merge_sha for row in det_reds}
    return len(merges - missed), len(merges)


def _ratio(numerator: float, denominator: float) -> float | None:
    return numerator / denominator if denominator else None


def _cell(value: object, spec: str = '') -> str:
    return 'no data' if value is None else format(value, spec)


def _table(header: Sequence[str], rows: Sequence[Sequence[str]]) -> str:
    lines = [header, ['---'] * len(header), *rows]
    return '\n'.join(f'| {" | ".join(line)} |' for line in lines)


def render_markdown(project: str, metrics: WeeklyMetrics) -> str:
    """*project*'s report; every metric without data reads 'no data', never 0."""
    summary = _table(
        ['project', 'role', 'task verifies', 'landings', 'task-role reds', 'change recall', 'merge-side recall',
         'skip share (runtime)', 'CPU saved (s)', 'extra lane verifies', 'registry drift', 'unattributable', 'excluded unconfirmable'],
        [[project, 'task', str(metrics.verifies), str(metrics.landings), _cell(metrics.task_role_reds),
          _cell(metrics.change_recall, '.2%'), _cell(metrics.merge_side_recall, '.2%'),
          _cell(metrics.skip_share_by_runtime, '.2%'),
          _cell(metrics.cpu_saved_s, '.1f'), str(metrics.extra_lane_verifies), str(metrics.registry_drift),
          str(metrics.unattributable), str(metrics.excluded_unconfirmable)]],
    )
    causes = _table(
        ['diff cause', 'escapes', 'per 100 landings'],
        [[str(cause), str(metrics.escapes_by_cause[cause]), _cell(metrics.escapes_per_100_landings[cause], '.2f')]
         for cause in DiffCause],
    )
    reasons = _table(
        ['skip reason', 'skipped seconds'],
        [[str(reason), f'{seconds:.1f}'] for reason, seconds in sorted(
            metrics.seconds_by_reason.items(), key=lambda item: (-item[1], item[0]),
        )] or [['no data', 'no data']],
    )
    return (
        f'## Task-role selection: {project}\n\n{summary}\n\n'
        f'### Escapes by diff cause\n\n{causes}\n\n### Skipped runtime by skip reason\n\n{reasons}\n'
    )


@dataclass(frozen=True)
class _Event:
    id: int
    task_id: str | None
    at: datetime
    data: Mapping[str, Any]


def _events(
    conn: sqlite3.Connection, event_type: EventType, *, since: datetime | None, until: datetime, task_ids: Sequence[str] = (),
) -> list[_Event]:
    """*event_type* rows stamped in [since, until] (any age when *since* is None), of *task_ids* when given, oldest first."""
    sql = 'SELECT id, task_id, timestamp, data FROM events WHERE event_type = ?'
    params: list[Any] = [event_type.value]
    if since is not None:
        sql += ' AND timestamp >= ?'
        params.append((since - timedelta(seconds=1)).isoformat())
    if task_ids:
        sql += f' AND task_id IN ({", ".join("?" * len(task_ids))})'
        params.extend(task_ids)
    rows = [
        _Event(row_id, task_id, datetime.fromisoformat(stamp), json.loads(data or '{}'))
        for row_id, task_id, stamp, data in conn.execute(sql, params)
    ]
    return sorted(
        (event for event in rows if (since is None or since <= event.at) and event.at <= until),
        key=lambda event: (event.at, event.id),
    )


def _prev_selection(verifies: Sequence[_Event], at: datetime) -> PrevRoleSelection | None:
    """The latest of *verifies* at or before *at* that recorded a selection."""
    prior = [event for event in verifies if event.at <= at and event.data.get('selection') is not None]
    if not prior:
        return None
    latest = prior[-1]
    return PrevRoleSelection(latest.id, TaskSelectionRecord.from_dict(latest.data['selection']))


def _git_blob(root: Path, sha: str | None, path: str) -> str | None:
    """*path*'s content at *sha*, or in the work tree when *sha* is None; None when absent."""
    if sha is None:
        file = root / path
        return file.read_text() if file.is_file() else None
    shown = subprocess.run(['git', '-C', str(root), 'show', f'{sha}:{path}'], capture_output=True, text=True)
    return shown.stdout if shown.returncode == 0 else None


def _runtimes(root: Path) -> dict[str, float]:
    """Seconds per test file: Σ its functions' median junit seconds, as scripts/cost_class_baseline.py prices them."""
    seconds: defaultdict[str, float] = defaultdict(float)
    for cost in census_outcomes(archived_junit_evidence(root, root)).costs:
        seconds[PytestFunction.of(cost.test).path] += cost.median_s
    return dict(seconds)


def _attributions(
    root: Path, conn: sqlite3.Connection, occurrences: Sequence[FlakeOccurrenceRow], until: datetime,
) -> list[RedNodeAttribution]:
    reds = [red for red in occurrences if red.call_site == FlakeCallSite.merge_gate]
    if not reds:
        return []
    first = min(datetime.fromisoformat(red.observed_at) for red in reds)
    main_health = [
        MainHealthRed(str(event.task_id), event.at)
        for event in _events(conn, EventType.merge_attempt, since=first - MAIN_SIDE_BEFORE, until=until + MAIN_SIDE_AFTER)
        if event.data.get('outcome') == 'main_health_red'
    ]
    skews = [
        HostSkew(str(event.data.get('host')), event.at)
        for event in _events(
            conn, EventType.verify_host_skew, since=first - RUNNER_FAULT_WINDOW, until=until + RUNNER_FAULT_WINDOW,
        )
    ]
    task_ids = sorted({red.task_id for red in reds if red.task_id is not None})
    verifies_by_task: defaultdict[str | None, list[_Event]] = defaultdict(list)
    for event in _events(conn, EventType.workflow_verify, since=None, until=until, task_ids=task_ids):
        verifies_by_task[event.task_id].append(event)
    prefixes = verify_modules(root)
    attributions = []
    for red in reds:
        main_side, runner_fault = cause_facts(red, main_health, skews)
        test_file = resolve_test_file(
            red.test_id, prefixes, lambda path, sha=red.merge_sha: _git_blob(root, sha, path) is not None,
        )
        prev = _prev_selection(verifies_by_task[red.task_id], datetime.fromisoformat(red.observed_at))
        attributions.append(attribute_red_node(
            red, test_file=test_file, prev=prev, main_side=main_side, runner_fault=runner_fault,
        ))
    return attributions


def _task_role_reds(root: Path, *, since: datetime, until: datetime) -> int | None:
    """The distinct task-stage runs in [since, until] with a failing or erroring execution; None without an outcome store."""
    db = verify_outcomes_db(root)
    if not db.is_file():
        return None
    executions = non_passing(db, since=since, until=until)
    if executions is None:
        return None
    return len({execution.run_key for execution in executions if execution.stage is Stage.TASK})


def project_report(root: Path, *, since: datetime, until: datetime) -> str:
    """Attribute *root*'s merge-gate reds in [since, until], record the attributions, and render its report."""
    db = runs_db(root)
    occurrences = [
        red for red in read_occurrences(db, since=since.isoformat())
        if datetime.fromisoformat(red.observed_at) <= until
    ]
    with closing(sqlite3.connect(f'file:{db}?mode=ro', uri=True)) as conn:
        verify_rows = _events(conn, EventType.workflow_verify, since=since, until=until)
        landings = sum(
            event.data.get('outcome') == 'done'
            for event in _events(conn, EventType.merge_attempt, since=since, until=until)
        )
        attributions = _attributions(root, conn, occurrences, until)
    record_attributions(db, [row for row in attributions if row.diff_caused is not None])
    guard_member = functools.cache(
        lambda sha, path: is_whole_tree_guard_module(_git_blob(root, sha, path)),
    )
    metrics = weekly_metrics(
        verifies=[
            TaskSelectionRecord.from_dict(event.data['selection'])
            for event in verify_rows if event.data.get('selection') is not None
        ],
        runtimes=_runtimes(root),
        attributions=attributions,
        landings=landings,
        task_role_reds=_task_role_reds(root, since=since, until=until),
        guard_member=guard_member,
    )
    return render_markdown(root.name, metrics)


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument(
        '--project-root', type=Path, action='append', dest='roots',
        help='a project root holding data/orchestrator/runs.db; repeatable (default: this checkout)',
    )
    parser.add_argument('--days', type=int, default=7, help='window length in days (default: 7)')
    parser.add_argument(
        '--until', type=datetime.fromisoformat, default=None, help='window end, ISO-8601 (default: now, UTC)',
    )
    parser.add_argument('--out', type=Path, help='markdown file to write (default: stdout)')
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    args = _parser().parse_args(argv)
    until: datetime = args.until or datetime.now(UTC)
    until = (until if until.tzinfo is not None else until.replace(tzinfo=UTC)).astimezone(UTC)
    since = until - timedelta(days=args.days)
    sections = [f'# Task-role selection recall, {since.isoformat()} to {until.isoformat()}\n']
    missing = []
    for root in args.roots or [_repo_root.REPO_ROOT]:
        if not runs_db(root).is_file():
            missing.append(runs_db(root))
            continue
        sections.append(project_report(root, since=since, until=until))
    for db in missing:
        print(f'selection_recall_weekly: no runs.db at {db}', file=sys.stderr)
    text = '\n'.join(sections)
    if args.out is None:
        sys.stdout.write(text)
    else:
        args.out.parent.mkdir(parents=True, exist_ok=True)
        args.out.write_text(text)
    return 1 if missing else 0


if __name__ == '__main__':
    sys.exit(main())
