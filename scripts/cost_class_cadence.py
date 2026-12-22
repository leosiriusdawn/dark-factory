#!/usr/bin/env python3
"""The weekly cost-class cadence: re-measure what each test cost class costs per verify module, report what
grew since the previous baseline, and file notable growth as findings (docs/test-cost-classes.md, "The weekly
cadence"). It is a report: nothing here refuses a landing (Leo's ruling of 2026-12-13 on gate 8399).

The offline lane runs it at main's head on every head advance (git.offline_lane_commands 'cost-class-cadence'),
and it measures at most once every --every-days. A due run prices the lane worktree's tests by the junit archived
under the main checkout (scripts/cost_class_baseline.py) and writes the week's baseline JSON and summary,
uncommitted because a lane command cannot commit, as <main checkout>/data/cost_class_baseline/
cost-class-baseline-<date>.json and .md. The previous baseline is the newest earlier record there, else the
committed orchestrator/tests/cost_class_baseline.json, which the first due run copies into the history. Notable
growth is filed per contract §13 (docs/quality-findings-contract.md) through verify_cache/defect_filing.py, one
finding per verify module.

A module's growth is offered again on every pass, due or not, until its filing settles (FilingState.settled), and
is measured from the record it first grew from; unsettled-growth.json in the history keeps each such module and
that record's date.

Every line it prints is a comment with no node separator, because the lane parses a generic command's output as
pytest output. It exits non-zero when it could not run (2), could not file growth it offered (3), or filed but
could not record which growth is still unsettled (4):

    PROJECT_ROOT="$PWD" uv run --project orchestrator python scripts/cost_class_cadence.py --every-days 7 --config dark-factory-orchestrator.yaml
"""
from __future__ import annotations

import argparse
import asyncio
import functools
import json
import math
import sys
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from types import MappingProxyType

import _checkout as _checkout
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
from cost_class_growth import GROWTH_TITLE, CellGrowth, growth, render_growth
from orchestrator.config import PROJECT_CONFIG_FILENAME, load_config
from orchestrator.verify_cache.audit_run import unlinked
from orchestrator.verify_cache.defect_filing import (
    CodeSite,
    DefectRow,
    DefectTable,
    Filed,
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
UNSETTLED_RELPATH = HISTORY_RELPATH / 'unsettled-growth.json'
_UNSETTLED_FORMAT = 1
#: At most this many growth findings per FILING_INTERVAL_HOURS, a bound on reviewer load. A due run can find the
#: window shut after a mid-week filing of carried growth; its growth is then carried until the window reopens.
FILING_CAP = 3
FILING_INTERVAL_HOURS = 144
COULD_NOT_RUN = 2
COULD_NOT_FILE = 3
COULD_NOT_RECORD = 4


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


class HistoryUnreadable(Exception):
    def __init__(self, path: Path, why: str) -> None:
        super().__init__(f'{path} in the cost-class history is unreadable: {why}')


@dataclass(frozen=True)
class _Record:
    path: Path
    text: str
    snapshot: Snapshot
    measured_on: date


@dataclass(frozen=True)
class _NoPrevious:
    why: str


def record_path(main_checkout: Path, day: date, suffix: str) -> Path:
    return main_checkout / HISTORY_RELPATH / f'{RECORD_PREFIX}{day.isoformat()}{suffix}'


def _read(path: Path) -> _Record:
    try:
        text = path.read_text(encoding='utf-8')
        snapshot = read_snapshot(text)
        return _Record(path, text, snapshot, date.fromisoformat(snapshot.measured_on))
    except (OSError, ValueError) as exc:
        raise HistoryUnreadable(path, f'{type(exc).__name__}: {exc}') from exc


def _newest_record(main_checkout: Path) -> _Record | None:
    """The history's newest baseline; record names carry ISO dates, so they sort by date."""
    records = sorted((main_checkout / HISTORY_RELPATH).glob(f'{RECORD_PREFIX}*.json'))
    return _read(records[-1]) if records else None


def _previous(tree: Path, newest: _Record | None) -> _Record | _NoPrevious:
    """The baseline this week's is compared with: the newest history record, else the committed one."""
    if newest is not None:
        return newest
    try:
        return _read(tree / BASELINE_RELPATH)
    except HistoryUnreadable as exc:
        return _NoPrevious(str(exc))


# --- growth not yet settled -----------------------------------------------------------------------------


def read_unsettled(main_checkout: Path) -> Mapping[str, date]:
    """Each module whose growth has not settled, with the date of the record that growth is measured from."""
    path = main_checkout / UNSETTLED_RELPATH
    try:
        return _parsed_unsettled(json.loads(path.read_text(encoding='utf-8')))
    except FileNotFoundError:
        return MappingProxyType({})
    except (OSError, ValueError) as exc:
        raise HistoryUnreadable(path, f'{type(exc).__name__}: {exc}') from exc


def _parsed_unsettled(raw: object) -> Mapping[str, date]:
    if not isinstance(raw, dict) or raw.get('format') != _UNSETTLED_FORMAT:
        raise ValueError(f'not a format {_UNSETTLED_FORMAT} document: {str(raw)[:200]}')
    modules = raw.get('modules')
    if not isinstance(modules, dict):
        raise ValueError(f'"modules" is not a map of module to date: {modules!r}')
    return MappingProxyType({module: _base_date(module, day) for module, day in modules.items()})


def _base_date(module: str, day: object) -> date:
    if not isinstance(day, str):
        raise ValueError(f'modules.{module} is not an ISO date: {day!r}')
    return date.fromisoformat(day)


def _write_unsettled(main_checkout: Path, modules: Mapping[str, date]) -> None:
    document = {'format': _UNSETTLED_FORMAT, 'modules': {module: day.isoformat() for module, day in modules.items()}}
    text = json.dumps(document, indent=2, sort_keys=True)
    atomic_write_text(main_checkout / UNSETTLED_RELPATH, f'{text}\n', mkdir=True)


def _carried(main_checkout: Path, unsettled: Mapping[str, date]) -> dict[str, _Record]:
    """The base record of each module whose growth has not settled."""
    records = {day: _read(record_path(main_checkout, day, '.json')) for day in sorted(set(unsettled.values()))}
    return {module: records[day] for module, day in sorted(unsettled.items())}


def _measured(inputs: CadenceInputs, measure_with: Callable[[Path, Path], Baseline]) -> Baseline | None:
    try:
        baseline = measure_with(inputs.main_checkout, inputs.tree)
    except (MetricsError, OSError, ValueError) as exc:
        say(f'the cadence could not run: {exc}')
        return None
    refused = refusal(baseline, inputs.main_checkout, inputs.tree)
    if refused is not None:
        say(f'the cadence could not run: {refused}; nothing written')
        return None
    return baseline


# --- growth findings ------------------------------------------------------------------------------------


def growth_rows(current: Snapshot, bases: Mapping[str, Snapshot]) -> tuple[DefectRow, ...]:
    """One growth row per module of *bases* with a notable cell, measured from that module's base."""
    rows: list[DefectRow] = []
    for module, base in bases.items():
        cells = [cell for cell in growth(base, current) if cell.module == module and cell.notable]
        if cells:
            rows.append(_growth_row(module, cells, base, current))
    return tuple(rows)


def _growth_row(module: str, cells: Sequence[CellGrowth], base: Snapshot, current: Snapshot) -> DefectRow:
    return DefectRow(
        site=CodeSite(module),
        table=DefectTable.COST_CLASS_GROWTH,
        tests=_costliest(cells),
        seconds=math.fsum(cell.delta_s for cell in cells),
        statement=_statement(module, cells, base, current),
    )


def _costliest(cells: Sequence[CellGrowth]) -> tuple[str, ...]:
    ranked = sorted((cost for cell in cells for cost in cell.after.top), key=lambda cost: (-cost.case_seconds, cost.test))
    return tuple(dict.fromkeys(cost.test for cost in ranked))


def _statement(module: str, cells: Sequence[CellGrowth], base: Snapshot, current: Snapshot) -> str:
    grown = '; '.join(
        f'{cell.cost_class.label} {cell.before.case_seconds:.1f} s → {cell.after.case_seconds:.1f} s '
        f'({cell.before.tests} → {cell.after.tests} tests)'
        for cell in cells
    )
    return (
        f'Per-pass test cost in {module} grew between the cost-class baseline of {base.measured_on} and that '
        f'of {current.measured_on}: {grown}. The thresholds are in docs/test-cost-classes.md ("The weekly '
        f'cadence"); the week\'s report is {HISTORY_RELPATH}/{RECORD_PREFIX}{current.measured_on}.md in the main '
        f'checkout.'
    )


@dataclass(frozen=True)
class _Offer:
    """The rows one pass offers, measured from each module's base record, and the growth still unsettled."""

    current: Snapshot
    bases: Mapping[str, _Record]
    unsettled: Mapping[str, date]

    @property
    def rows(self) -> tuple[DefectRow, ...]:
        return growth_rows(self.current, {module: record.snapshot for module, record in self.bases.items()})

    def offered(self, rows: Sequence[DefectRow]) -> dict[str, date]:
        return {row.site.anchor: self.bases[row.site.anchor].measured_on for row in rows}

    def kept(self, rows: Sequence[DefectRow]) -> dict[str, date]:
        """The unsettled growth while *rows* are filed: every offered module, carried ones at their older date."""
        return {**self.offered(rows), **self.unsettled}


async def _file(inputs: CadenceInputs, filer: Filer, offer: _Offer, rows: Sequence[DefectRow]) -> int:
    """File *rows*, then keep as unsettled the offered modules whose rows did not settle; the attempt runs with
    no rows too, so the tickets of earlier weeks resolve. COULD_NOT_FILE when offered rows could not be filed;
    COULD_NOT_RECORD when the filing was answered but the unsettled growth could not be rewritten."""
    filed = await _attempt(inputs, filer, offer.current, rows)
    if filed is not None:
        settled = {outcome.row.site.anchor for outcome in filed.outcomes if outcome.state.settled}
        try:
            _write_unsettled(inputs.main_checkout, {
                module: day for module, day in offer.offered(rows).items() if module not in settled
            })
        except OSError as exc:
            say(f'the cadence could not record the growth not yet settled: {exc}')
            return COULD_NOT_RECORD
    could_not_file = filed is None or filed.lookup_failure is not None
    return COULD_NOT_FILE if rows and could_not_file else 0


async def _attempt(inputs: CadenceInputs, filer: Filer, current: Snapshot, rows: Sequence[DefectRow]) -> Filed | None:
    """The filer's answer, or None when it raised; either way the outcome is printed."""
    run = FilingRun(
        inputs.main_checkout, Instrument.COST_CLASS_CADENCE, f'cost-class-cadence-{current.measured_on}',
        inputs.now, load_area_map(inputs.main_checkout),
    )
    try:
        filed = await filer(rows, FILING_CAP, FILING_INTERVAL_HOURS, run)
    except FilingNotStarted as exc:
        say(f'filing skipped: {exc}')
        return None
    except (OSError, ValueError) as exc:
        say(f'filing stopped, perhaps after submitting: {type(exc).__name__}: {exc}')
        return None
    counts = ', '.join(f'{state}: {count}' for state, count in filed.counts().items())
    say(f'filing of {len(rows)} growth rows: {counts}')
    if filed.lookup_failure is not None:
        say(f'the task server did not answer the key lookup: {filed.lookup_failure}')
    return filed


# --- one run --------------------------------------------------------------------------------------------


async def run_cadence(inputs: CadenceInputs, seams: CadenceSeams, every_days: int) -> int:
    """Measure when the newest baseline is *every_days* old or there is none, write the week's baseline and
    what grew since the previous one, and file notable growth; between due runs, offer again the growth not yet
    settled. COULD_NOT_RUN, COULD_NOT_FILE or COULD_NOT_RECORD when it could not, else 0."""
    try:
        newest = _newest_record(inputs.main_checkout)
        unsettled = read_unsettled(inputs.main_checkout)
        carried = _carried(inputs.main_checkout, unsettled)
    except HistoryUnreadable as exc:
        say(f'the cadence could not run: {exc}')
        return COULD_NOT_RUN
    if newest is not None and inputs.today < newest.measured_on + timedelta(days=every_days):
        due = newest.measured_on + timedelta(days=every_days)
        say(f'not due: the newest baseline was measured on {newest.measured_on}; next due {due}')
        return await _offer_again(inputs, seams.filer, _Offer(newest.snapshot, carried, unsettled))
    return await _due_run(inputs, seams, every_days, newest, carried, unsettled)


async def _offer_again(inputs: CadenceInputs, filer: Filer, offer: _Offer) -> int:
    """Between due runs, file again the growth whose filing has not settled; nothing else is written."""
    if not offer.unsettled:
        return 0
    rows = offer.rows
    say(f'offering again the growth of {len(rows)} modules not yet settled')
    return await _file(inputs, filer, offer, rows)


async def _due_run(
    inputs: CadenceInputs, seams: CadenceSeams, every_days: int, newest: _Record | None,
    carried: Mapping[str, _Record], unsettled: Mapping[str, date],
) -> int:
    baseline = _measured(inputs, seams.measure)
    if baseline is None:
        return COULD_NOT_RUN
    document = render_json(baseline, measured_on=inputs.today.isoformat())
    current = read_snapshot(document)
    previous = _previous(inputs.tree, newest)
    offer = _Offer(current, _bases(current, previous, carried), unsettled)
    rows = offer.rows
    if isinstance(previous, _NoPrevious):
        say(f'no comparison: {previous.why}')
    week = _Week(inputs, every_days, baseline, document, current, previous, carried)
    try:
        if newest is None and isinstance(previous, _Record):
            atomic_write_text(record_path(inputs.main_checkout, previous.measured_on, '.json'), previous.text, mkdir=True)
        _write_unsettled(inputs.main_checkout, offer.kept(rows))
        week.write()
    except OSError as exc:
        say(f'the cadence could not write the week\'s baseline: {exc}')
        return COULD_NOT_RUN
    say(f'growth to offer in {len(rows)} modules; {len(unsettled)} modules carried unsettled from earlier runs')
    return await _file(inputs, seams.filer, offer, rows)


def _bases(current: Snapshot, previous: _Record | _NoPrevious, carried: Mapping[str, _Record]) -> dict[str, _Record]:
    """Each current module's base: the record its unsettled growth is measured from, else the previous one."""
    bases: dict[str, _Record] = {}
    for module in current.cells:
        base = carried.get(module, previous)
        if isinstance(base, _Record):
            bases[module] = base
    return bases


@dataclass(frozen=True)
class _Week:
    """The week's baseline JSON and its summary, with what grew since the previous baseline."""

    inputs: CadenceInputs
    every_days: int
    baseline: Baseline
    document: str
    current: Snapshot
    previous: _Record | _NoPrevious
    carried: Mapping[str, _Record]

    def write(self) -> None:
        json_path, md_path = (record_path(self.inputs.main_checkout, self.inputs.today, suffix) for suffix in ('.json', '.md'))
        summary = render_summary(
            self.baseline, measured_on=self.inputs.today.isoformat(), command=_command(self.every_days),
            json_path=str(json_path.relative_to(self.inputs.main_checkout)),
        )
        atomic_write_text(json_path, self.document, mkdir=True)
        sections = '\n\n'.join([self._growth_section(), *self._unsettled_sections()])
        atomic_write_text(md_path, f'{summary}\n{sections}\n', mkdir=True)
        say(f'wrote {json_path} and {md_path}')

    def _growth_section(self) -> str:
        if isinstance(self.previous, _NoPrevious):
            return f'{GROWTH_TITLE}\n\nNo comparison: {self.previous.why}'
        previous = self.previous.snapshot
        return render_growth(previous, self.current, growth(previous, self.current))

    def _unsettled_sections(self) -> list[str]:
        """One section per base of the growth carried unsettled into this run, oldest first."""
        bases = {record.measured_on: record.snapshot for record in self.carried.values()}
        return [
            render_growth(
                base, self.current,
                [cell for cell in growth(base, self.current) if self._carried_from(cell.module, day)],
                title=f'## Growth not yet settled, since {day}',
            )
            for day, base in sorted(bases.items())
        ]

    def _carried_from(self, module: str, day: date) -> bool:
        record = self.carried.get(module)
        return record is not None and record.measured_on == day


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
