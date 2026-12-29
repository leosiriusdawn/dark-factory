"""The weekly task-role change-recall report: what the task-role verify's test selection skipped, and what that cost.

One pass per project reads its window through
orchestrator/src/orchestrator/selection_recall.py::window_metrics, which
attributes each merge-gate red node to the task-role verify before it and
defines every metric this report shows. A red's module-relative test id
resolves under the verify modules orchestrator.config.discover_module_configs
finds, the discovery that gives the orchestrator, and so the selector governor,
its modules. This script prices each test file,
upserts the labelled attributions
(orchestrator/src/orchestrator/red_node_attribution.py::record_attributions),
and renders one markdown report.

A file's seconds are the sum of its test functions' median junit seconds in the
retained verify archive, the pricing of scripts/cost_class_baseline.py.
"""
from __future__ import annotations

import argparse
import sys
from collections import defaultdict
from collections.abc import Sequence
from datetime import UTC, datetime, timedelta
from pathlib import Path

import _checkout as _checkout
import _repo_root as _repo_root
from orchestrator.config import discover_module_configs
from orchestrator.red_node_attribution import DiffCause, record_attributions
from orchestrator.selection_recall import WeeklyMetrics, window_metrics
from shared.project_layout import runs_db
from suite_census_evidence import PytestFunction, archived_junit_evidence
from suite_census_outcomes import census_outcomes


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
        f'### Escapes by diff cause\n\n{causes}\n\n### Skipped runtime by skip reason\n\n{reasons}\n\n'
        f'### Would-be selection (log mode)\n\n{_would_be(metrics)}\n'
    )


def _would_be(metrics: WeeklyMetrics) -> str:
    """The would-be escapes and per-leg seconds; one 'no data' row each when no verify logged a selector."""
    escapes, rates, legs = (
        metrics.would_escapes_by_cause, metrics.would_escapes_per_100_landings, metrics.would_seconds_by_leg,
    )
    causes = _table(
        ['diff cause', 'would escapes', 'per 100 landings'],
        [[str(cause), str(escapes[cause]), _cell(rates[cause], '.2f')] for cause in DiffCause]
        if escapes is not None and rates is not None else [['no data', 'no data', 'no data']],
    )
    seconds = _table(
        ['would-be leg', 'would-skip seconds', 'would-add seconds'],
        [[module, f'{leg.would_skip_s:.1f}', f'{leg.would_add_s:.1f}'] for module, leg in legs.items()]
        if legs else [['no data', 'no data', 'no data']],
    )
    return f'{causes}\n\n{seconds}'


def _runtimes(root: Path) -> dict[str, float]:
    """Seconds per test file: Σ its functions' median junit seconds, as scripts/cost_class_baseline.py prices them."""
    seconds: defaultdict[str, float] = defaultdict(float)
    for cost in census_outcomes(archived_junit_evidence(root, root)).costs:
        seconds[PytestFunction.of(cost.test).path] += cost.median_s
    return dict(seconds)


def project_report(root: Path, *, since: datetime, until: datetime) -> str:
    """Attribute *root*'s merge-gate reds in [since, until], record the attributions, and render its report."""
    reading = window_metrics(
        root, since=since, until=until, runtimes=_runtimes(root), prefixes=tuple(discover_module_configs(root)),
    )
    record_attributions(runs_db(root), [row for row in reading.attributions if row.diff_caused is not None])
    return render_markdown(root.name, reading.metrics)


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
