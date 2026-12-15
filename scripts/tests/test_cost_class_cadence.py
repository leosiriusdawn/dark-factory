"""scripts/cost_class_cadence.py: the weekly lane command that re-measures the cost-class baseline,
compares it with the previous one and files notable growth."""
from __future__ import annotations

import asyncio
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from types import MappingProxyType

import cost_class_baseline as ccb
import cost_class_cadence as cadence
import pytest
from cost_class_baseline import Baseline, CellTotal, ClassCell, PassCost
from orchestrator.verify_cache.defect_filing import (
    CodeSite,
    DefectRow,
    DefectTable,
    Filed,
    FilingInProgress,
    FilingRun,
    FilingState,
    Instrument,
    RowOutcome,
)
from suite_census_outcomes import SourceWindow

from df_pytest_cost_class import CostClass

SMALL, MEDIUM, LARGE, HOST = CostClass.SMALL, CostClass.MEDIUM, CostClass.LARGE, CostClass.HOST
TODAY = date(2026, 12, 14)
NOW = datetime(2026, 12, 14, 6, 0, tzinfo=UTC)
EVERY_DAYS = 7
_ZERO = ClassCell(tests=0, case_seconds=0.0, p50_s=None, p90_s=None, top=())

TEST_M = 'orchestrator/tests/test_m.py::test_m'
TEST_A = 'orchestrator/tests/test_a.py::test_a'
TEST_B = 'orchestrator/tests/test_b.py::test_b'

Cells = dict[str, dict[CostClass, ClassCell]]


def _cell(tests: int, seconds: float, *top: tuple[str, float]) -> ClassCell:
    return ClassCell(
        tests=tests, case_seconds=seconds, p50_s=None, p90_s=None,
        top=tuple(PassCost(test=name, case_seconds=cost, runs=3, total_s=3 * cost) for name, cost in top),
    )


def _baseline(cells: Cells, *, sha: str = 'c' * 40, present: bool = True) -> Baseline:
    full = MappingProxyType({
        module: MappingProxyType({cost_class: classes.get(cost_class, _ZERO) for cost_class in CostClass})
        for module, classes in cells.items()
    })
    pooled = MappingProxyType({
        cost_class: ClassCell(
            tests=sum(classes[cost_class].tests for classes in full.values()),
            case_seconds=sum(classes[cost_class].case_seconds for classes in full.values()),
            p50_s=None, p90_s=None, top=(),
        )
        for cost_class in CostClass
    })
    window = SourceWindow(
        source='df-junit', pattern='data/verify-logs/*/attempt-*.junit-*.xml.gz', present=present,
        artefacts=5 if present else 0, first='2026-12-08T00:00:00Z' if present else None,
        last='2026-12-14T00:00:00Z' if present else None,
    )
    return Baseline(
        window=window, measured_tree_sha=sha, runs=5, unresolved=0, unattributed=0, module_class_fallback=0,
        cells=full, classes=pooled,
    )


PREVIOUS: Cells = {
    'orchestrator': {SMALL: _cell(10, 100.0), MEDIUM: _cell(50, 1000.0)},
    'sampler': {SMALL: _cell(5, 17.9)},
}
GROWN: Cells = {
    'orchestrator': {
        SMALL: _cell(12, 160.0, (TEST_A, 30.0), (TEST_B, 20.0)),
        MEDIUM: _cell(55, 1100.0, (TEST_M, 50.0)),
    },
    'sampler': {SMALL: _cell(5, 18.0, ('sampler/tests/test_s.py::test_s', 1.0))},
    'cockpit': {SMALL: _cell(2, 500.0, ('cockpit/tests/test_c.py::test_c', 400.0))},
}
STEADY: Cells = {
    'orchestrator': {SMALL: _cell(10, 101.0, (TEST_A, 30.0)), MEDIUM: _cell(50, 1001.0, (TEST_M, 50.0))},
    'sampler': {SMALL: _cell(5, 17.9, ('sampler/tests/test_s.py::test_s', 1.0))},
}


class _Measure:
    """Answers each measurement with *baseline*, or raises *raises*; records what it was asked to measure."""

    def __init__(self, baseline: Baseline | None = None, raises: Exception | None = None) -> None:
        self.baseline = baseline
        self.raises = raises
        self.calls: list[tuple[Path, Path]] = []

    def __call__(self, project_root: Path, tree_root: Path) -> Baseline:
        self.calls.append((project_root, tree_root))
        if self.raises is not None:
            raise self.raises
        assert self.baseline is not None
        return self.baseline


@dataclass(frozen=True)
class _Unanswered:
    """A filing attempt whose key lookup the task server did not answer."""

    failure: str = 'find_tasks_by_metadata: ConnectError: connection refused'


UNANSWERED = _Unanswered()
_Answer = FilingState | _Unanswered | Exception


class _RecordingFiler:
    """Records each filing call and answers it with *answers* in turn, then with *otherwise*: one state for every
    offered row, an unanswered lookup, or an exception it raises."""

    def __init__(self, *answers: _Answer, otherwise: _Answer = FilingState.FILED) -> None:
        self.answers = list(answers)
        self.otherwise = otherwise
        self.calls: list[tuple[tuple[DefectRow, ...], int, float, FilingRun]] = []

    async def __call__(self, rows, cap: int, since_last_filing_hours: float, run: FilingRun) -> Filed:
        self.calls.append((tuple(rows), cap, since_last_filing_hours, run))
        answer = self.answers.pop(0) if self.answers else self.otherwise
        if isinstance(answer, Exception):
            raise answer
        if isinstance(answer, _Unanswered):
            return Filed(
                outcomes=tuple(_outcome(row, FilingState.NOT_YET_FILED, answer.failure) for row in rows),
                server_answered=False, lookup_failure=answer.failure, submitted=0,
            )
        outcomes = tuple(_outcome(row, answer) for row in rows)
        return Filed(outcomes=outcomes, server_answered=True, lookup_failure=None, submitted=0)

    def offered(self, call: int = -1) -> tuple[DefectRow, ...]:
        return self.calls[call][0]


def _outcome(row: DefectRow, state: FilingState, reason: str | None = None) -> RowOutcome:
    return RowOutcome(row=row, key=row.site.anchor, state=state, reason=reason)


class _StateBlockingFiler(_RecordingFiler):
    """A _RecordingFiler that, when called, puts a non-empty directory where the unsettled-growth state is
    rewritten after filing, so that rewrite fails."""

    def __init__(self, state: Path, *answers: _Answer, otherwise: _Answer = FilingState.FILED) -> None:
        super().__init__(*answers, otherwise=otherwise)
        self.state = state

    async def __call__(self, rows, cap: int, since_last_filing_hours: float, run: FilingRun) -> Filed:
        self.state.unlink(missing_ok=True)
        self.state.mkdir(parents=True)
        (self.state / 'blocker').write_text('')
        return await super().__call__(rows, cap, since_last_filing_hours, run)


class _Project:
    """A main checkout and a lane tree under *root*, the tree holding a committed baseline."""

    def __init__(self, root: Path, committed: Cells | None = PREVIOUS) -> None:
        self.main = root / 'main'
        self.tree = root / 'tree'
        self.main.mkdir()
        self.tree.mkdir()
        if committed is not None:
            self.write(self.tree / ccb.BASELINE_RELPATH, committed, measured_on='2026-12-05', sha='e' * 40)

    @staticmethod
    def write(path: Path, cells: Cells, *, measured_on: str, sha: str) -> None:
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(ccb.render_json(_baseline(cells, sha=sha), measured_on=measured_on))

    def history(self) -> Path:
        return self.main / cadence.HISTORY_RELPATH

    def record(self, day: date, suffix: str = '.json') -> Path:
        return self.history() / f'cost-class-baseline-{day.isoformat()}{suffix}'

    def add_record(self, day: date, cells: Cells, sha: str) -> None:
        self.write(self.record(day), cells, measured_on=day.isoformat(), sha=sha)

    def unsettled(self) -> Path:
        return self.main / cadence.UNSETTLED_RELPATH

    def run(
        self, measure: _Measure, filer: _RecordingFiler, every_days: int = EVERY_DAYS, *,
        today: date = TODAY, now: datetime = NOW,
    ) -> int:
        inputs = cadence.CadenceInputs(tree=self.tree, main_checkout=self.main, today=today, now=now)
        seams = cadence.CadenceSeams(measure=measure, filer=filer)
        return asyncio.run(cadence.run_cadence(inputs, seams, every_days))


@pytest.fixture
def project(tmp_path: Path) -> _Project:
    return _Project(tmp_path)


class TestDue:
    @pytest.mark.parametrize('days_ago', [1, EVERY_DAYS - 1])
    def test_a_recent_baseline_is_not_due_and_nothing_runs(self, project, days_ago, capsys):
        project.add_record(TODAY - timedelta(days=days_ago), PREVIOUS, 'a' * 40)
        measure, filer = _Measure(_baseline(GROWN)), _RecordingFiler()
        assert project.run(measure, filer) == 0
        assert (measure.calls, filer.calls) == ([], [])
        assert [path.name for path in project.history().iterdir()] == [project.record(TODAY - timedelta(days=days_ago)).name]
        assert 'not due' in capsys.readouterr().out

    def test_a_baseline_every_days_old_is_due(self, project):
        project.add_record(TODAY - timedelta(days=EVERY_DAYS), PREVIOUS, 'a' * 40)
        measure = _Measure(_baseline(STEADY))
        assert project.run(measure, _RecordingFiler()) == 0
        assert measure.calls == [(project.main, project.tree)]


class TestWritten:
    def test_an_empty_history_compares_with_the_committed_baseline(self, project):
        assert project.run(_Measure(_baseline(GROWN)), _RecordingFiler()) == 0
        summary = project.record(TODAY, '.md').read_text()
        assert '## Since the previous baseline' in summary
        assert '2026-12-05' in summary and 'e' * 40 in summary

    def test_the_weeks_json_reads_back_as_the_measured_cells(self, project):
        project.run(_Measure(_baseline(GROWN)), _RecordingFiler())
        snapshot = ccb.read_snapshot(project.record(TODAY).read_text())
        assert snapshot.measured_on == TODAY.isoformat()
        assert snapshot.cells['orchestrator'][SMALL] == CellTotal(
            tests=12, case_seconds=160.0, top=(PassCost(TEST_A, 30.0, 3, 90.0), PassCost(TEST_B, 20.0, 3, 60.0)),
        )
        assert tuple(snapshot.cells) == tuple(sorted(GROWN))

    def test_the_weeks_summary_names_its_json(self, project):
        project.run(_Measure(_baseline(GROWN)), _RecordingFiler())
        summary = project.record(TODAY, '.md').read_text()
        assert summary.startswith(f'# Cost-class baseline, {TODAY.isoformat()}')
        assert f'`{cadence.HISTORY_RELPATH / f"cost-class-baseline-{TODAY.isoformat()}.json"}`' in summary

    def test_the_newest_history_record_is_the_previous_baseline(self, project):
        project.add_record(date(2026, 11, 30), PREVIOUS, 'a' * 40)
        project.add_record(date(2026, 12, 7), PREVIOUS, 'd' * 40)
        project.run(_Measure(_baseline(GROWN)), _RecordingFiler())
        growth = project.record(TODAY, '.md').read_text().split('## Since the previous baseline')[1]
        assert '2026-12-07' in growth and 'd' * 40 in growth
        assert 'e' * 40 not in growth and 'a' * 40 not in growth

    def test_an_unreadable_committed_baseline_skips_the_comparison_but_not_the_filing(self, tmp_path, capsys):
        project = _Project(tmp_path, committed=None)
        filer = _RecordingFiler()
        assert project.run(_Measure(_baseline(GROWN)), filer) == 0
        summary = project.record(TODAY, '.md').read_text()
        assert '## Since the previous baseline' in summary and str(ccb.BASELINE_RELPATH) in summary
        assert project.record(TODAY).is_file()
        assert [rows for rows, *_ in filer.calls] == [()]
        assert str(ccb.BASELINE_RELPATH) in capsys.readouterr().out


class TestFiling:
    def test_one_call_with_the_cap_window_and_cadence_run(self, project):
        filer = _RecordingFiler()
        project.run(_Measure(_baseline(GROWN)), filer)
        [(_rows, cap, hours, run)] = filer.calls
        assert (cap, hours) == (cadence.FILING_CAP, cadence.FILING_INTERVAL_HOURS) == (3, 144)
        assert (run.project_root, run.instrument, run.run_id, run.at) == (
            project.main, Instrument.COST_CLASS_CADENCE, f'cost-class-cadence-{TODAY.isoformat()}', NOW,
        )

    def test_one_row_per_module_with_notable_growth(self, project):
        filer = _RecordingFiler()
        project.run(_Measure(_baseline(GROWN)), filer)
        [(rows, *_)] = filer.calls
        [row] = rows
        assert (row.site, row.table) == (CodeSite('orchestrator'), DefectTable.COST_CLASS_GROWTH)
        assert row.seconds == pytest.approx(160.0)
        assert row.tests == (TEST_M, TEST_A, TEST_B)

    def test_the_statement_names_each_grown_class_and_both_baselines(self, project):
        filer = _RecordingFiler()
        project.run(_Measure(_baseline(GROWN)), filer)
        [(row,), *_] = filer.calls[0]
        assert 'small 100.0 s → 160.0 s (10 → 12 tests)' in row.statement
        assert 'medium 1000.0 s → 1100.0 s (50 → 55 tests)' in row.statement
        assert '2026-12-05' in row.statement and TODAY.isoformat() in row.statement
        assert 'sampler' not in row.statement and 'cockpit' not in row.statement

    def test_nothing_notable_still_runs_the_filer_with_no_rows(self, project):
        filer = _RecordingFiler()
        assert project.run(_Measure(_baseline(STEADY)), filer) == 0
        assert [rows for rows, *_ in filer.calls] == [()]


class TestCouldNotRun:
    def test_a_refused_measurement_writes_and_files_nothing(self, project, capsys):
        filer = _RecordingFiler()
        assert project.run(_Measure(_baseline({}, present=False)), filer) == 2
        assert not project.history().exists() and filer.calls == []
        assert 'nothing written' in capsys.readouterr().out

    @pytest.mark.parametrize('raised', [
        ValueError('no verify module'), OSError('an archived junit file is unreadable'),
    ], ids=['value-error', 'os-error'])
    def test_a_measurement_that_raises_writes_and_files_nothing(self, project, capsys, raised):
        filer = _RecordingFiler()
        assert project.run(_Measure(raises=raised), filer) == cadence.COULD_NOT_RUN
        assert not project.history().exists() and filer.calls == []
        out = capsys.readouterr().out
        assert str(raised) in out
        assert all(line.startswith('# ') for line in out.splitlines())

    def test_a_corrupt_newest_record_is_named(self, project, capsys):
        project.add_record(date(2026, 11, 30), PREVIOUS, 'a' * 40)
        corrupt = project.record(date(2026, 12, 7))
        corrupt.write_text('{"schema_version": 1')
        measure, filer = _Measure(_baseline(GROWN)), _RecordingFiler()
        assert project.run(measure, filer) == 2
        assert str(corrupt) in capsys.readouterr().out
        assert (measure.calls, filer.calls) == ([], [])


class TestOutput:
    def test_every_line_is_a_comment_with_no_node_separator(self, project, capsys):
        project.run(_Measure(_baseline(GROWN)), _RecordingFiler())
        lines = capsys.readouterr().out.splitlines()
        assert lines
        assert all(line.startswith('# ') for line in lines)
        assert not any('::' in line for line in lines)



WEEK_AGO = TODAY - timedelta(days=EVERY_DAYS)
NEXT_WEEK = TODAY + timedelta(days=EVERY_DAYS)
LATER_TODAY = NOW + timedelta(hours=1)
UNSETTLED_DEFECT = 'review:13851:7e6fbafc5a96'
UNSETTLED_ANSWERS = [
    FilingState.NOT_YET_FILED, FilingState.AWAITING_TICKET, UNANSWERED,
    FilingInProgress(Path('/df/data/verify_cache/defect_filing/cost-class-cadence.json.lock')),
]
UNSETTLED_IDS = ['not-yet-filed', 'awaiting-ticket', 'unanswered-lookup', 'filing-in-progress']
SETTLED_ANSWERS = [FilingState.FILED, FilingState.ALREADY_KEYED, FilingState.DROPPED]


class TestUnsettledGrowth:
    """Growth whose filing has not settled is offered again on every pass until it settles, and a later due run
    measures it from the baseline it was first measured from."""

    @staticmethod
    def _project(tmp_path: Path) -> _Project:
        project = _Project(tmp_path)
        project.add_record(WEEK_AGO, PREVIOUS, 'a' * 40)
        return project

    @staticmethod
    def _later_today(project: _Project, measure: _Measure, filer: _RecordingFiler) -> int:
        return project.run(measure, filer, now=LATER_TODAY)

    @staticmethod
    def _next_week(project: _Project, measure: _Measure, filer: _RecordingFiler) -> int:
        return project.run(measure, filer, today=NEXT_WEEK, now=NOW + timedelta(days=EVERY_DAYS))

    @staticmethod
    def _orchestrator_row(rows: tuple[DefectRow, ...]) -> DefectRow:
        [row] = rows
        assert (row.site, row.table) == (CodeSite('orchestrator'), DefectTable.COST_CLASS_GROWTH)
        assert row.seconds == pytest.approx(160.0)
        return row

    @pytest.mark.defect(UNSETTLED_DEFECT)
    @pytest.mark.parametrize('answer', UNSETTLED_ANSWERS, ids=UNSETTLED_IDS)
    def test_a_pass_later_that_day_offers_the_unsettled_row_again(self, tmp_path, answer):
        project = self._project(tmp_path)
        measure, filer = _Measure(_baseline(GROWN)), _RecordingFiler(otherwise=answer)
        project.run(measure, filer)

        self._later_today(project, measure, filer)

        assert len(measure.calls) == 1 and len(filer.calls) == 2
        row = self._orchestrator_row(filer.offered())
        assert WEEK_AGO.isoformat() in row.statement and TODAY.isoformat() in row.statement
        run = filer.calls[-1][3]
        assert (run.run_id, run.instrument, run.at) == (
            f'cost-class-cadence-{TODAY.isoformat()}', Instrument.COST_CLASS_CADENCE, LATER_TODAY,
        )

    @pytest.mark.defect(UNSETTLED_DEFECT)
    @pytest.mark.parametrize('answer', UNSETTLED_ANSWERS, ids=UNSETTLED_IDS)
    def test_the_next_due_run_offers_it_again_from_its_own_base(self, tmp_path, answer):
        project = self._project(tmp_path)
        measure, filer = _Measure(_baseline(GROWN)), _RecordingFiler(otherwise=answer)
        project.run(measure, filer)
        self._later_today(project, measure, filer)

        self._next_week(project, measure, filer)

        assert len(measure.calls) == 2
        row = self._orchestrator_row(filer.offered())
        assert WEEK_AGO.isoformat() in row.statement and NEXT_WEEK.isoformat() in row.statement
        assert TODAY.isoformat() not in row.statement

    @pytest.mark.parametrize('answer', SETTLED_ANSWERS, ids=[state.name for state in SETTLED_ANSWERS])
    def test_settled_growth_is_not_offered_again(self, tmp_path, answer):
        project = self._project(tmp_path)
        measure, filer = _Measure(_baseline(GROWN)), _RecordingFiler(answer)
        project.run(measure, filer)

        assert self._later_today(project, measure, filer) == 0
        assert (len(measure.calls), len(filer.calls)) == (1, 1)
        self._next_week(project, measure, filer)
        assert filer.offered() == ()

    def test_a_row_offered_again_and_then_settled_is_not_offered_after(self, tmp_path):
        project = self._project(tmp_path)
        measure = _Measure(_baseline(GROWN))
        filer = _RecordingFiler(FilingState.NOT_YET_FILED, FilingState.FILED)
        project.run(measure, filer)
        self._later_today(project, measure, filer)
        self._orchestrator_row(filer.offered())

        project.run(measure, filer, now=LATER_TODAY + timedelta(hours=1))
        assert len(filer.calls) == 2
        self._next_week(project, measure, filer)
        assert filer.offered() == ()

    def test_a_carried_module_that_no_longer_grew_leaves_the_state_and_is_not_offered_after(self, tmp_path):
        project = self._project(tmp_path)
        filer = _RecordingFiler(FilingState.NOT_YET_FILED)
        project.run(_Measure(_baseline(GROWN)), filer)
        assert dict(cadence.read_unsettled(project.main)) == {'orchestrator': WEEK_AGO}

        assert self._next_week(project, _Measure(_baseline(STEADY)), filer) == 0
        assert filer.offered() == ()
        assert dict(cadence.read_unsettled(project.main)) == {}

        later = project.run(
            _Measure(_baseline(STEADY)), filer, today=NEXT_WEEK, now=NOW + timedelta(days=EVERY_DAYS, hours=1),
        )
        assert (later, len(filer.calls)) == (0, 2)

    def test_a_state_that_cannot_be_rewritten_after_filing_is_named_and_could_not_record(self, tmp_path, capsys):
        project = self._project(tmp_path)
        filer = _StateBlockingFiler(project.unsettled())

        assert project.run(_Measure(_baseline(GROWN)), filer) == cadence.COULD_NOT_RECORD
        assert cadence.COULD_NOT_RECORD == 4
        assert filer.offered()
        assert str(project.unsettled()) in capsys.readouterr().out

    @pytest.mark.defect(UNSETTLED_DEFECT)
    def test_the_first_due_run_copies_the_committed_baseline_into_the_history(self, project):
        project.run(_Measure(_baseline(GROWN)), _RecordingFiler())
        committed = project.tree / ccb.BASELINE_RELPATH
        copy = project.record(date(2026, 12, 5))
        assert copy.read_text() == committed.read_text()
        assert ccb.read_snapshot(copy.read_text()) == ccb.read_snapshot(committed.read_text())

    @pytest.mark.defect(UNSETTLED_DEFECT)
    def test_growth_unsettled_from_the_committed_baseline_is_offered_again_from_it(self, project):
        measure, filer = _Measure(_baseline(GROWN)), _RecordingFiler(FilingState.NOT_YET_FILED)
        project.run(measure, filer)

        self._next_week(project, measure, filer)

        row = self._orchestrator_row(filer.offered())
        assert '2026-12-05' in row.statement and TODAY.isoformat() not in row.statement

    def test_the_next_due_run_reports_growth_not_yet_settled_in_a_section_of_its_own(self, tmp_path):
        project = self._project(tmp_path)
        measure = _Measure(_baseline(GROWN))
        project.run(measure, _RecordingFiler(FilingState.NOT_YET_FILED))

        self._next_week(project, measure, _RecordingFiler())

        md = project.record(NEXT_WEEK, '.md').read_text()
        [carried] = _headings_after_growth(md)
        assert WEEK_AGO.isoformat() in carried
        marks = _marks(md.split(carried, 1)[1])
        assert {module for module, _class in marks} == {'orchestrator'}
        assert {label for (_module, label), mark in marks.items() if mark == 'notable'} == {'small', 'medium'}

    def test_a_due_run_with_nothing_carried_adds_no_such_section(self, tmp_path):
        project = self._project(tmp_path)
        project.run(_Measure(_baseline(GROWN)), _RecordingFiler(FilingState.NOT_YET_FILED))
        assert _headings_after_growth(project.record(TODAY, '.md').read_text()) == []

    @pytest.mark.parametrize('text', [
        '{"format": 1', '{"format": 2, "modules": {}}', '{"format": 1}', '{"format": 1, "modules": []}',
        '{"format": 1, "modules": {"orchestrator": 7}}', '{"format": 1, "modules": {"orchestrator": "soon"}}',
    ], ids=['not-json', 'unknown-format', 'no-modules', 'modules-not-a-map', 'date-not-a-string', 'not-a-date'])
    @pytest.mark.parametrize('newest_days_ago', [1, EVERY_DAYS], ids=['not-due', 'due'])
    def test_an_unreadable_state_file_is_named_and_nothing_runs(self, project, text, newest_days_ago, capsys):
        project.add_record(TODAY - timedelta(days=newest_days_ago), PREVIOUS, 'a' * 40)
        project.unsettled().write_text(text)
        measure, filer = _Measure(_baseline(GROWN)), _RecordingFiler()

        assert project.run(measure, filer) == cadence.COULD_NOT_RUN
        assert str(project.unsettled()) in capsys.readouterr().out
        assert (measure.calls, filer.calls) == ([], [])

    @pytest.mark.parametrize('newest_days_ago', [1, EVERY_DAYS], ids=['not-due', 'due'])
    def test_a_carried_module_whose_base_record_is_missing_is_named(self, project, newest_days_ago, capsys):
        project.add_record(TODAY - timedelta(days=newest_days_ago), PREVIOUS, 'a' * 40)
        project.unsettled().write_text('{"format": 1, "modules": {"orchestrator": "2026-11-30"}}')
        filer = _RecordingFiler()

        assert project.run(_Measure(_baseline(GROWN)), filer) == cadence.COULD_NOT_RUN
        assert str(project.record(date(2026, 11, 30))) in capsys.readouterr().out
        assert filer.calls == []

    def test_a_pass_offering_rows_again_prints_only_comments_with_no_node_separator(self, tmp_path, capsys):
        project = self._project(tmp_path)
        measure, filer = _Measure(_baseline(GROWN)), _RecordingFiler(otherwise=FilingState.NOT_YET_FILED)
        project.run(measure, filer)
        capsys.readouterr()

        self._later_today(project, measure, filer)

        assert filer.offered()
        lines = capsys.readouterr().out.splitlines()
        assert lines
        assert all(line.startswith('# ') for line in lines)
        assert not any('::' in line for line in lines)


COULD_NOT_FILE_ANSWERS = [
    FilingInProgress(Path('/df/data/verify_cache/defect_filing/cost-class-cadence.json.lock')),
    OSError('the task server connection dropped after a submission'),
    UNANSWERED,
]
COULD_NOT_FILE_IDS = ['filing-in-progress', 'os-error', 'unanswered-lookup']


def _reason(answer: _Answer) -> str:
    return answer.failure if isinstance(answer, _Unanswered) else str(answer)


class TestCouldNotFile:
    """Growth a run offered and could not file reaches the lane as exit 3, not as a comment line under exit 0."""

    @pytest.mark.parametrize('answer', COULD_NOT_FILE_ANSWERS, ids=COULD_NOT_FILE_IDS)
    def test_a_due_run_that_could_not_file_its_growth_exits_3_and_still_writes_the_week(
        self, project, answer, capsys,
    ):
        assert project.run(_Measure(_baseline(GROWN)), _RecordingFiler(otherwise=answer)) == cadence.COULD_NOT_FILE
        assert cadence.COULD_NOT_FILE == 3
        assert _reason(answer) in capsys.readouterr().out
        assert project.record(TODAY).is_file() and project.record(TODAY, '.md').is_file()

    @pytest.mark.parametrize('answer', COULD_NOT_FILE_ANSWERS, ids=COULD_NOT_FILE_IDS)
    def test_a_pass_that_could_not_file_carried_growth_exits_3(self, tmp_path, answer, capsys):
        project = _Project(tmp_path)
        project.add_record(WEEK_AGO, PREVIOUS, 'a' * 40)
        measure = _Measure(_baseline(GROWN))
        project.run(measure, _RecordingFiler(FilingState.NOT_YET_FILED))
        capsys.readouterr()

        filer = _RecordingFiler(otherwise=answer)
        assert project.run(measure, filer, now=LATER_TODAY) == cadence.COULD_NOT_FILE
        assert filer.offered()
        assert _reason(answer) in capsys.readouterr().out

    @pytest.mark.parametrize('answer', COULD_NOT_FILE_ANSWERS, ids=COULD_NOT_FILE_IDS)
    def test_the_same_failure_with_no_row_offered_exits_0_and_is_reported(self, project, answer, capsys):
        filer = _RecordingFiler(otherwise=answer)
        assert project.run(_Measure(_baseline(STEADY)), filer) == 0
        assert filer.offered() == ()
        assert _reason(answer) in capsys.readouterr().out

    @pytest.mark.parametrize('answer', [FilingState.NOT_YET_FILED, FilingState.AWAITING_TICKET])
    def test_an_answered_filing_that_left_rows_unsettled_exits_0(self, project, answer):
        filer = _RecordingFiler(otherwise=answer)
        assert project.run(_Measure(_baseline(GROWN)), filer) == 0
        assert filer.offered()


def _headings_after_growth(md: str) -> list[str]:
    """The '## ' headings that follow the week's 'Since the previous baseline' section."""
    after = md.split('## Since the previous baseline', 1)[1]
    return [line for line in after.splitlines() if line.startswith('## ')]


def _marks(section: str) -> dict[tuple[str, str], str]:
    """The growth table's last column, keyed by (module, class)."""
    lines = [line for line in section.splitlines() if line.startswith('|')][2:]
    cells = [[cell.strip() for cell in line.strip().strip('|').split('|')] for line in lines]
    return {(row[0], row[1]): row[-1] for row in cells}
