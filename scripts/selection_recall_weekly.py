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
  CPU saved is the numerator. The skipped seconds split by skip reason.
- diff cause of a red node: runner when a verify_host_skew row names its runner
  within RUNNER_FAULT_WINDOW; else main_side when a merge_attempt
  main_health_red row on its task falls within [-MAIN_SIDE_BEFORE,
  +MAIN_SIDE_AFTER] of it; else det for fails_in_isolation and flaky for
  passes_in_isolation. An unconfirmable red has no cause and enters no metric
  but its own excluded count (R1 §3.4: unlabelled, never a label).
- escape: a red node whose file the task-role verify before it skipped,
  counted per diff cause and per 100 landings (merge_attempt outcome 'done').
  A red with no prior task verify, or whose file is unresolved, is
  unattributable and counts only as such.
- extra lane verifies: the distinct merges with a det escape, each a merge
  verify the task role could have spared.
- change recall: (task-role red verifies + det-red merge verifies with no
  skipped det file) / (task-role red verifies + every det-red merge verify).
  A det red whose file the task role ran was not catchable earlier, since the
  task tree lacked the defect, so it counts as caught on time. Task-role reds
  have no per-node record, so they count per verify.
- registry drift: the distinct det-escape files that are not whole-tree guard
  members at their merge sha, which the guard registry would have kept.
"""
from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime, timedelta

from orchestrator.flake_ledger import FlakeOccurrenceRow
from orchestrator.red_node_attribution import DiffCause, RedNodeAttribution
from orchestrator.verify_selection import SelectionReason, TaskSelectionRecord, selection_of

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
    task_role_reds: int
    skip_share_by_runtime: float | None
    cpu_saved_s: float | None
    seconds_by_reason: Mapping[SelectionReason, float]
    escapes_by_cause: Mapping[DiffCause, int]
    escapes_per_100_landings: Mapping[DiffCause, float | None]
    extra_lane_verifies: int
    change_recall: float | None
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
    task_role_reds: int,
    guard_member: Callable[[str | None, str], bool],
) -> WeeklyMetrics:
    """The window's metrics, as the module docstring defines them."""
    priced_s, skipped_s, by_reason = _skipped_runtime(verifies, runtimes)
    labelled = [row for row in attributions if row.diff_caused is not None]
    attributed = [row for row in labelled if row.skipped_at_prev_role is not None]
    escapes = [row for row in attributed if row.skipped_at_prev_role]
    det_escapes = [row for row in escapes if row.diff_caused is DiffCause.DET]
    escapes_by_cause = {cause: sum(row.diff_caused is cause for row in escapes) for cause in DiffCause}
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
        change_recall=_change_recall(task_role_reds, [row for row in attributed if row.diff_caused is DiffCause.DET]),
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


def _change_recall(task_role_reds: int, det_reds: Sequence[RedNodeAttribution]) -> float | None:
    missed = {row.merge_sha for row in det_reds if row.skipped_at_prev_role}
    merges = {row.merge_sha for row in det_reds}
    return _ratio(task_role_reds + len(merges - missed), task_role_reds + len(merges))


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
        ['project', 'role', 'task verifies', 'landings', 'task-role reds', 'change recall', 'skip share (runtime)',
         'CPU saved (s)', 'extra lane verifies', 'registry drift', 'unattributable', 'excluded unconfirmable'],
        [[project, 'task', str(metrics.verifies), str(metrics.landings), str(metrics.task_role_reds),
          _cell(metrics.change_recall, '.2%'), _cell(metrics.skip_share_by_runtime, '.2%'),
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
