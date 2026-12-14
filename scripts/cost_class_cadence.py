#!/usr/bin/env python3
"""The weekly cost-class cadence: re-measure what each test cost class costs per verify module, report what
grew since the previous baseline, and file notable growth as findings (docs/test-cost-classes.md, "The weekly
cadence"). It is a report: nothing here refuses a landing (Leo's ruling of 2026-12-13 on gate 8399).

The offline lane runs it at main's head on every head advance (git.offline_lane_commands 'cost-class-cadence'),
and it measures at most once every --every-days. A due run prices the lane worktree's tests by the junit archived
under the main checkout (scripts/cost_class_baseline.py) and writes the week's baseline JSON and summary,
uncommitted because a lane command cannot commit, as <main checkout>/data/cost_class_baseline/
cost-class-baseline-<date>.json and .md. The previous baseline is the newest earlier record there, else the
committed orchestrator/tests/cost_class_baseline.json. Notable growth is filed per contract §13
(docs/quality-findings-contract.md) through verify_cache/defect_filing.py, one finding per verify module.

Every line it prints is a comment with no node separator, because the lane parses a generic command's output as
pytest output; it exits non-zero only when it could not run:

    PROJECT_ROOT="$PWD" uv run --project orchestrator python scripts/cost_class_cadence.py --every-days 7 --config dark-factory-orchestrator.yaml
"""
from __future__ import annotations

import argparse
import asyncio
import functools
import math
import sys
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from pathlib import Path

import _repo_root as _repo_root
from cost_class_baseline import (
    BASELINE_RELPATH,
    Baseline,
    Snapshot,
    measure,
    read_snapshot,
    refusal,
    render_json,
    render_summary,
)
from cost_class_growth import CellGrowth, growth, render_growth
from orchestrator.config import PROJECT_CONFIG_FILENAME, load_config
from orchestrator.verify_cache.audit_run import unlinked
from orchestrator.verify_cache.defect_filing import (
    CodeSite,
    DefectRow,
    DefectTable,
    Filer,
    FilingNotStarted,
    FilingRun,
    Instrument,
    file_rows,
)
from shared.finding_area import load_area_map
from shared.project_layout import CheckoutRootError, main_checkout_of
from shared.safe_io import atomic_write_text
from source_measures import MetricsError

HISTORY_RELPATH = Path('data/cost_class_baseline')
RECORD_PREFIX = 'cost-class-baseline-'
#: At most this many growth findings per FILING_INTERVAL_HOURS, which sits under the weekly cadence so a run
#: that starts a few hours early still finds the window open.
FILING_CAP = 3
FILING_INTERVAL_HOURS = 144
COULD_NOT_RUN = 2
_GROWTH_TITLE = '## Since the previous baseline'


@dataclass(frozen=True)
class CadenceInputs:
    """What one run reads: the lane tree it classes, the main checkout holding the archive and the history, and
    the date and time it runs at."""

    tree: Path
    main_checkout: Path
    today: date
    now: datetime


@dataclass(frozen=True)
class CadenceSeams:
    """Where a run reaches the archive or the task server: the measurement and the bound filer."""

    measure: Callable[[Path, Path], Baseline]
    filer: Filer


class RecordUnreadable(Exception):
    def __init__(self, path: Path, why: str) -> None:
        super().__init__(f'the cost-class baseline {path} is unreadable: {why}')


@dataclass(frozen=True)
class _Record:
    path: Path
    snapshot: Snapshot
    measured_on: date


@dataclass(frozen=True)
class _NoPrevious:
    why: str


def record_path(main_checkout: Path, day: date, suffix: str) -> Path:
    return main_checkout / HISTORY_RELPATH / f'{RECORD_PREFIX}{day.isoformat()}{suffix}'


def _read(path: Path) -> _Record:
    try:
        snapshot = read_snapshot(path.read_text(encoding='utf-8'))
        return _Record(path, snapshot, date.fromisoformat(snapshot.measured_on))
    except (OSError, ValueError) as exc:
        raise RecordUnreadable(path, f'{type(exc).__name__}: {exc}') from exc


def _newest_record(main_checkout: Path) -> _Record | None:
    """The history's newest baseline; record names carry ISO dates, so they sort by date."""
    records = sorted((main_checkout / HISTORY_RELPATH).glob(f'{RECORD_PREFIX}*.json'))
    return _read(records[-1]) if records else None


def _previous(tree: Path, newest: _Record | None) -> Snapshot | _NoPrevious:
    """The baseline this week's is compared with: the newest history record, else the committed one."""
    if newest is not None:
        return newest.snapshot
    try:
        return _read(tree / BASELINE_RELPATH).snapshot
    except RecordUnreadable as exc:
        return _NoPrevious(str(exc))


def _measured(inputs: CadenceInputs, measure_with: Callable[[Path, Path], Baseline]) -> Baseline | None:
    try:
        baseline = measure_with(inputs.main_checkout, inputs.tree)
    except (MetricsError, ValueError) as exc:
        say(f'the cadence could not run: {exc}')
        return None
    refused = refusal(baseline, inputs.main_checkout, inputs.tree)
    if refused is not None:
        say(f'the cadence could not run: {refused}; nothing written')
        return None
    return baseline


# --- growth findings ------------------------------------------------------------------------------------


def growth_rows(previous: Snapshot, current: Snapshot, growths: Sequence[CellGrowth]) -> tuple[DefectRow, ...]:
    """One growth row per verify module with a notable cell, in the order *growths* lists the modules."""
    notable: dict[str, list[CellGrowth]] = {}
    for cell in growths:
        if cell.notable:
            notable.setdefault(cell.module, []).append(cell)
    return tuple(_growth_row(module, cells, previous, current) for module, cells in notable.items())


def _growth_row(module: str, cells: Sequence[CellGrowth], previous: Snapshot, current: Snapshot) -> DefectRow:
    return DefectRow(
        site=CodeSite(module),
        table=DefectTable.COST_CLASS_GROWTH,
        tests=_costliest(cells),
        seconds=math.fsum(cell.delta_s for cell in cells),
        statement=_statement(module, cells, previous, current),
    )


def _costliest(cells: Sequence[CellGrowth]) -> tuple[str, ...]:
    ranked = sorted((cost for cell in cells for cost in cell.after.top), key=lambda cost: (-cost.case_seconds, cost.test))
    return tuple(dict.fromkeys(cost.test for cost in ranked))


def _statement(module: str, cells: Sequence[CellGrowth], previous: Snapshot, current: Snapshot) -> str:
    grown = '; '.join(
        f'{cell.cost_class.label} {cell.before.case_seconds:.1f} s → {cell.after.case_seconds:.1f} s '
        f'({cell.before.tests} → {cell.after.tests} tests)'
        for cell in cells
    )
    return (
        f'Per-pass test cost in {module} grew between the cost-class baseline of {previous.measured_on} and that '
        f'of {current.measured_on}: {grown}. The thresholds are in docs/test-cost-classes.md ("The weekly '
        f'cadence"); the week\'s report is {HISTORY_RELPATH}/{RECORD_PREFIX}{current.measured_on}.md in the main '
        f'checkout.'
    )


async def _file(inputs: CadenceInputs, filer: Filer, rows: Sequence[DefectRow]) -> None:
    """File *rows*; the attempt runs with none too, so the tickets of earlier weeks resolve."""
    run = FilingRun(
        inputs.main_checkout, Instrument.COST_CLASS_CADENCE, f'cost-class-cadence-{inputs.today.isoformat()}',
        inputs.now, load_area_map(inputs.main_checkout),
    )
    try:
        filed = await filer(rows, FILING_CAP, FILING_INTERVAL_HOURS, run)
    except FilingNotStarted as exc:
        say(f'filing skipped: {exc}')
        return
    counts = ', '.join(f'{state}: {count}' for state, count in filed.counts().items())
    say(f'filing of {len(rows)} growth rows: {counts}')
    if filed.lookup_failure is not None:
        say(f'the task server did not answer the key lookup: {filed.lookup_failure}')


# --- one run --------------------------------------------------------------------------------------------


async def run_cadence(inputs: CadenceInputs, seams: CadenceSeams, every_days: int) -> int:
    """Measure when the newest baseline is *every_days* old or there is none, write the week's baseline and
    what grew since the previous one, and file notable growth; 0 unless it could not run."""
    try:
        newest = _newest_record(inputs.main_checkout)
    except RecordUnreadable as exc:
        say(f'the cadence could not run: {exc}')
        return COULD_NOT_RUN
    if newest is not None and inputs.today < newest.measured_on + timedelta(days=every_days):
        due = newest.measured_on + timedelta(days=every_days)
        say(f'not due: the newest baseline was measured on {newest.measured_on}; next due {due}')
        return 0
    baseline = _measured(inputs, seams.measure)
    if baseline is None:
        return COULD_NOT_RUN
    document = render_json(baseline, measured_on=inputs.today.isoformat())
    current = read_snapshot(document)
    previous = _previous(inputs.tree, newest)
    if isinstance(previous, _NoPrevious):
        say(f'no comparison: {previous.why}')
        growths, section = (), f'{_GROWTH_TITLE}\n\nNo comparison: {previous.why}'
    else:
        growths = growth(previous, current)
        section = render_growth(previous, current, growths)
    json_path, md_path = (record_path(inputs.main_checkout, inputs.today, suffix) for suffix in ('.json', '.md'))
    summary = render_summary(
        baseline, measured_on=inputs.today.isoformat(), command=_command(every_days),
        json_path=str(json_path.relative_to(inputs.main_checkout)),
    )
    try:
        atomic_write_text(json_path, document, mkdir=True)
        atomic_write_text(md_path, f'{summary}\n{section}\n', mkdir=True)
    except OSError as exc:
        say(f'the cadence could not write the week\'s baseline: {exc}')
        return COULD_NOT_RUN
    rows = () if isinstance(previous, _NoPrevious) else growth_rows(previous, current, growths)
    say(f'wrote {json_path} and {md_path}')
    say(f'{sum(cell.notable for cell in growths)} notable cells in {len(rows)} modules')
    await _file(inputs, seams.filer, rows)
    return 0


def _command(every_days: int) -> str:
    return f'python scripts/cost_class_cadence.py --every-days {every_days}'


# --- the command line -----------------------------------------------------------------------------------

_DEFAULT_CONFIG = _repo_root.REPO_ROOT / PROJECT_CONFIG_FILENAME


def _every_days(text: str) -> int:
    days = int(text)
    if days < 1:
        raise argparse.ArgumentTypeError(f'must be a whole number of days, 1 or more: {text}')
    return days


def argument_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog='cost_class_cadence.py',
        description='Re-measure the cost-class baseline when due, and report and file what grew.',
    )
    parser.add_argument(
        '--every-days', type=_every_days, required=True,
        help='measure when the newest baseline is this many days old',
    )
    parser.add_argument('--config', type=Path, default=_DEFAULT_CONFIG, help='the orchestrator config of the tree')
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    args = argument_parser().parse_args(argv)
    try:
        config = load_config(args.config)
        tree = Path(config.project_root)
        main_checkout = main_checkout_of(tree)
    except (CheckoutRootError, OSError, ValueError) as exc:
        say(f'cannot resolve the config or the main checkout: {exc}')
        return COULD_NOT_RUN
    now = datetime.now(UTC)
    inputs = CadenceInputs(tree=tree, main_checkout=main_checkout, today=now.date(), now=now)
    seams = CadenceSeams(measure=measure, filer=functools.partial(file_rows, config.fused_memory.url))
    return asyncio.run(run_cadence(inputs, seams, args.every_days))


def say(line: str) -> None:
    """Print *line* as a comment with no node separator, so the lane's failure parse reads nothing from it."""
    for part in line.splitlines() or ['']:
        print(f'# {unlinked(part)}', flush=True)


if __name__ == '__main__':
    sys.exit(main())
