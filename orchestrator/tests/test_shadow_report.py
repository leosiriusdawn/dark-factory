"""The C5 implementer-shape report over shadow_cells rows (evals/shadow_report.py).

Driven through ``read_shadow_report`` against a real runs.db, real result JSONs
and real production invocations, all seeded through ``_shadow_report_seed``. The
text is the full report's (``_shadow_report_seed.rendered``), read back through
its section titles.
"""

from __future__ import annotations

import json
import statistics
from datetime import timedelta
from pathlib import Path

import pytest
import pytest_asyncio
from _shadow_judge_seed import judging_rows, seat, seed_judged_task, write_judgement
from _shadow_report_seed import (
    ALL_SETTLED_COLUMNS,
    ALL_SETTLED_TITLE,
    ARCHITECT_COLUMNS,
    ARCHITECT_TITLE,
    BLOCKED_REVIEW_METRICS,
    CANDIDATE,
    CONTRACTED_COLUMNS,
    INCUMBENT,
    LOST_TO_RESTARTS,
    OPENED_AT,
    OTHER_CANDIDATE,
    PROJECT_ID,
    STRATA_COLUMNS,
    STRATA_TITLE,
    UNREVIEWED_METRICS,
    SeededProject,
    all_settled_rows,
    architect_header,
    architect_rows,
    failing_landed_test,
    make_project,
    not_portable_landed_test,
    passing_landed_test,
    rendered,
    seed_architect_cell,
    seed_cell,
    seed_consequence_chain,
    seed_production_cost,
    seed_restart_line,
    seed_scored_cell,
    seed_tipped_cell,
    seed_two_lines,
    table_header,
    table_row,
    table_rows,
    titled_rows,
    write_landed_record,
)
from shared.project_layout import runs_db

from orchestrator.evals.landed_test_records import ArmRecord, landed_tests_path
from orchestrator.evals.landed_test_report import line_shares
from orchestrator.evals.results import ResultStore
from orchestrator.evals.shadow_cell_readings import UnsupportedShapeError
from orchestrator.evals.shadow_judge_records import JudgeName, PairJudgement, Side, judgements_path
from orchestrator.evals.shadow_judge_report import JUDGING_TITLE, build_judging_report
from orchestrator.evals.shadow_report import (
    LineTag,
    ReportLine,
    RunsDbMissingError,
    ShadowReport,
    read_shadow_report,
)
from orchestrator.run_store import ShadowCell, ShadowCellQuery
from orchestrator.shadow_run_contract import CellEndReason
from orchestrator.shadow_types import CostBasis, ReferenceKind, ShadowCellState, ShadowShape

_AFTER_OPEN = OPENED_AT + timedelta(hours=1)


@pytest.fixture
def project(tmp_path: Path) -> SeededProject:
    return make_project(tmp_path)


async def _report(
    project: SeededProject, *, candidate: str | None = None, n_min: int = 12,
    control: str | None = None,
) -> ShadowReport:
    return await read_shadow_report(
        project.db_path,
        project_id=PROJECT_ID,
        shape=ShadowShape.IMPLEMENTER,
        candidate=candidate,
        n_min=n_min,
        control=control,
    )


def _line(
    report: ShadowReport, candidate: str, cost_basis: CostBasis = CostBasis.METERED,
) -> ReportLine:
    [line] = [
        line for line in report.lines
        if (line.key.candidate, line.key.cost_basis) == (candidate, cost_basis)
    ]
    return line


class TestCounts:
    @pytest.mark.asyncio
    async def test_settled_cells_split_by_reference_and_ended_cells_by_state(self, project):
        seed_scored_cell(project)
        seed_scored_cell(project)
        seed_scored_cell(project, reference_kind=ReferenceKind.NONE)
        for state in (
            ShadowCellState.CAP_EXCLUDED,
            ShadowCellState.EXPIRED,
            ShadowCellState.FAILED,
            ShadowCellState.OPENED,
            ShadowCellState.RUNNING,
            ShadowCellState.AWAITING_REFERENCE,
        ):
            seed_cell(project.store, state=state)

        line = _line(await _report(project), CANDIDATE)

        assert (line.pairs, line.unpaired) == (2, 1)
        assert (line.cap_excluded, line.expired, line.failed) == (1, 1, 1)

    @pytest.mark.asyncio
    async def test_a_cell_excluded_as_stuck_is_counted_stuck_not_cap_excluded_nor_failed(
        self, project,
    ):
        seed_cell(
            project.store, state=ShadowCellState.CAP_EXCLUDED, reason=CellEndReason.STUCK.value,
        )
        seed_cell(
            project.store, state=ShadowCellState.CAP_EXCLUDED,
            reason=CellEndReason.PROVIDER_LIMIT.value,
        )

        report = await _report(project)

        line = _line(report, CANDIDATE)
        assert (line.stuck, line.cap_excluded, line.failed) == (1, 1, 0)
        assert (line.to_dict()['stuck'], line.to_dict()['cap_excluded']) == (1, 1)
        row = table_row(await rendered(project), CANDIDATE)
        assert (row['stuck'], row['cap_excluded'], row['failed']) == ('1', '1', '0')

    @pytest.mark.asyncio
    async def test_a_cap_excluded_row_whose_reason_is_no_end_reason_is_refused_naming_the_cell(
        self, project,
    ):
        unreadable = seed_cell(
            project.store, state=ShadowCellState.CAP_EXCLUDED,
            reason=f'{CellEndReason.STUCK.value}:after 25h',
        )

        with pytest.raises(ValueError, match=unreadable.cell_id):
            await _report(project)

    @pytest.mark.asyncio
    async def test_a_candidate_with_only_in_flight_cells_still_gets_a_line(self, project):
        seed_cell(project.store, candidate=OTHER_CANDIDATE, state=ShadowCellState.OPENED)

        line = _line(await _report(project), OTHER_CANDIDATE)

        assert (line.pairs, line.unpaired, line.primary.n) == (0, 0, 0)

    @pytest.mark.asyncio
    async def test_cells_of_another_shape_or_project_are_not_read(self, project):
        seed_scored_cell(project)
        seed_scored_cell(project, shape=ShadowShape.ARCHITECT)
        seed_scored_cell(project, project_id='other-project')

        report = await _report(project)

        assert [line.key.shape for line in report.lines] == [ShadowShape.IMPLEMENTER]
        assert report.lines[0].pairs == 1


class TestRestarts:
    """Cells an orchestrator restart touched: re-run, or lost to restarts (task 11773)."""

    @pytest.mark.asyncio
    async def test_a_cell_lost_to_restarts_is_counted_apart_from_failed(self, project):
        seed_restart_line(project)

        report = await _report(project)

        line = _line(report, CANDIDATE)
        assert (line.failed, line.lost_to_restarts) == (1, 1)
        row = table_row(await rendered(project), CANDIDATE)
        assert (row['failed'], row['lost to restarts']) == ('1', '1')

    @pytest.mark.asyncio
    async def test_every_cell_with_more_than_one_attempt_counts_as_re_run(self, project):
        seed_restart_line(project)

        report = await _report(project)

        assert _line(report, CANDIDATE).rerun == 2
        assert table_row(await rendered(project), CANDIDATE)['re-run'] == '2'

    @pytest.mark.asyncio
    async def test_an_unmeasured_abandoned_attempt_renders_the_line_unmeasured(self, project):
        seed_restart_line(project)

        report = await _report(project)

        line = _line(report, CANDIDATE)
        assert (line.abandoned_cost_usd, line.abandoned_cost_credits) == (None, None)
        assert table_row(await rendered(project), CANDIDATE)['abandoned $'] == 'unmeasured'

    @pytest.mark.asyncio
    async def test_a_cell_lost_at_its_first_attempt_renders_the_line_unmeasured(self, project):
        seed_scored_cell(project)
        seed_cell(
            project.store, state=ShadowCellState.FAILED, reason=LOST_TO_RESTARTS,
            abandoned_cost_usd=None, abandoned_cost_credits=None,
        )

        report = await _report(project)

        line = _line(report, CANDIDATE)
        assert (line.rerun, line.lost_to_restarts) == (0, 1)
        assert (line.abandoned_cost_usd, line.abandoned_cost_credits) == (None, None)
        assert table_row(await rendered(project), CANDIDATE)['abandoned $'] == 'unmeasured'
        [payload] = json.loads(json.dumps(report.to_dict()))['lines']
        assert payload['abandoned_cost_usd'] is None

    @pytest.mark.asyncio
    async def test_a_measured_abandoned_attempt_renders_its_dollars(self, project):
        seed_scored_cell(
            project, attempts=2, abandoned_cost_usd=0.5, abandoned_cost_credits=0.0,
        )

        report = await _report(project)

        line = _line(report, CANDIDATE)
        assert (line.rerun, line.abandoned_cost_usd) == (1, 0.5)
        assert table_row(await rendered(project), CANDIDATE)['abandoned $'] == '0.50'

    @pytest.mark.asyncio
    async def test_a_line_with_no_re_run_cell_shows_no_abandoned_spend(self, project):
        seed_scored_cell(project)
        seed_cell(project.store, state=ShadowCellState.FAILED)

        report = await _report(project)

        line = _line(report, CANDIDATE)
        assert (line.rerun, line.lost_to_restarts, line.abandoned_cost_usd) == (0, 0, 0.0)
        row = table_row(await rendered(project), CANDIDATE)
        assert (row['re-run'], row['lost to restarts'], row['abandoned $']) == ('0', '0', '-')

    @pytest.mark.asyncio
    async def test_only_the_finishing_attempts_spend_drives_dollars_per_usable(self, project):
        seed_restart_line(project)

        report = await _report(project)

        assert _line(report, CANDIDATE).candidate_cost.usd_per_outcome == 2.0
        assert table_row(await rendered(project), CANDIDATE)['$/usable cand'] == '2.00'

    @pytest.mark.asyncio
    async def test_the_json_line_carries_the_restart_counts_and_abandoned_spend(self, project):
        seed_restart_line(project)

        payload = json.loads(json.dumps((await _report(project)).to_dict()))

        [line] = payload['lines']
        assert (line['failed'], line['lost_to_restarts'], line['rerun']) == (1, 1, 2)
        assert (line['abandoned_cost_usd'], line['abandoned_cost_credits']) == (None, None)

    @pytest.mark.asyncio
    async def test_the_header_names_the_restart_columns(self, project):
        seed_restart_line(project)

        header = table_header(await rendered(project))

        assert {'lost to restarts', 're-run', 'abandoned $'} <= set(header)
        assert header.index('lost to restarts') == header.index('failed') + 1
        assert header.index('abandoned $') == header.index('$/usable inc') + 1


class TestPrimaryOutcome:
    @pytest.mark.asyncio
    async def test_the_paired_difference_is_candidate_usable_minus_a_landed_production(
        self, project,
    ):
        for _ in range(3):
            seed_scored_cell(project)
        seed_scored_cell(project, metrics=BLOCKED_REVIEW_METRICS)

        report = await _report(project)
        line = _line(report, CANDIDATE)

        assert (line.primary.n, line.primary.mean) == (4, -0.25)
        assert line.primary.ci_low is not None and line.primary.ci_high is not None
        assert report.complete is True

    @pytest.mark.asyncio
    async def test_an_unmeasured_gate_is_not_usable(self, project):
        seed_scored_cell(project)
        seed_scored_cell(project, metrics={'tests_pass': None})

        line = _line(await _report(project), CANDIDATE)

        assert line.primary.mean == -0.5


class TestReviewVerdict:
    @pytest.mark.asyncio
    async def test_green_gates_with_no_completed_review_are_unreviewed_and_never_paired(
        self, project,
    ):
        seed_scored_cell(project, cost_usd=4.0)
        unreviewed = seed_scored_cell(project, cost_usd=100.0, metrics=UNREVIEWED_METRICS)
        await seed_production_cost(
            project.db_path, PROJECT_ID, unreviewed.task_id, 1000.0, _AFTER_OPEN,
        )

        report = await _report(project)
        line = _line(report, CANDIDATE)

        assert (line.pairs, line.unpaired, line.unreviewed) == (1, 0, 1)
        assert (line.primary.n, line.primary.mean) == (1, 0.0)
        assert line.candidate_cost.usd_per_outcome == 4.0
        assert line.incumbent_cost.usd_per_outcome == 0.0
        assert line.to_dict()['unreviewed'] == 1
        assert table_row(await rendered(project), CANDIDATE)['unreviewed'] == '1'

    @pytest.mark.asyncio
    async def test_an_unreviewed_cell_without_a_landing_is_unreviewed_not_unpaired(self, project):
        seed_scored_cell(project, reference_kind=ReferenceKind.NONE, metrics=UNREVIEWED_METRICS)

        line = _line(await _report(project), CANDIDATE)

        assert (line.pairs, line.unpaired, line.unreviewed) == (0, 0, 1)

    @pytest.mark.asyncio
    async def test_a_last_review_with_blocking_issues_is_a_pair_that_is_not_usable(self, project):
        seed_scored_cell(project, metrics=BLOCKED_REVIEW_METRICS)

        line = _line(await _report(project), CANDIDATE)

        assert (line.pairs, line.unreviewed, line.primary.mean) == (1, 0, -1.0)

    @pytest.mark.asyncio
    async def test_a_passing_review_on_the_final_tree_is_a_usable_pair(self, project):
        seed_scored_cell(project)

        line = _line(await _report(project), CANDIDATE)

        assert (line.pairs, line.unreviewed, line.primary.mean) == (1, 0, 0.0)


class TestCostPerUsable:
    @pytest.mark.asyncio
    async def test_both_sides_are_costed_over_pairs_only(self, project):
        pairs = [
            seed_scored_cell(project, cost_usd=1.0),
            seed_scored_cell(project, cost_usd=2.0),
            seed_scored_cell(project, cost_usd=3.0, metrics={'lint_clean': False}),
        ]
        unpaired = seed_scored_cell(project, reference_kind=ReferenceKind.NONE, cost_usd=7.0)
        failed = seed_cell(project.store, state=ShadowCellState.FAILED, cost_usd=50.0)
        for cell in pairs:
            await seed_production_cost(project.db_path, PROJECT_ID, cell.task_id, 5.0, _AFTER_OPEN)
        await seed_production_cost(
            project.db_path, PROJECT_ID, pairs[0].task_id, 100.0, OPENED_AT - timedelta(hours=1),
        )
        for cell in (unpaired, failed):
            await seed_production_cost(project.db_path, PROJECT_ID, cell.task_id, 1000.0, _AFTER_OPEN)

        line = _line(await _report(project), CANDIDATE)

        assert line.candidate_cost.usd_per_outcome == 3.0
        assert line.incumbent_cost.usd_per_outcome == 5.0

    @pytest.mark.asyncio
    async def test_no_usable_outcome_has_no_cost_per_usable(self, project):
        seed_scored_cell(project, cost_usd=2.0, metrics={'tests_pass': False})
        seed_cell(project.store, candidate=OTHER_CANDIDATE, state=ShadowCellState.RUNNING)

        report = await _report(project)

        assert _line(report, CANDIDATE).candidate_cost.usd_per_outcome is None
        idle = _line(report, OTHER_CANDIDATE)
        assert idle.candidate_cost.usd_per_outcome is None
        assert idle.incumbent_cost.usd_per_outcome is None


class TestCostPerOutcome:
    """Both cost columns are one quantity: a side's dollars over that side's usable outcomes on the pairs."""

    @pytest.mark.asyncio
    async def test_production_is_costed_over_its_own_usable_outcomes_not_the_candidates(
        self, project,
    ):
        pairs = [
            seed_scored_cell(project, cost_usd=1.0),
            seed_scored_cell(project, cost_usd=2.0, metrics={'tests_pass': False}),
        ]
        for cell in pairs:
            await seed_production_cost(project.db_path, PROJECT_ID, cell.task_id, 4.0, _AFTER_OPEN)

        line = _line(await _report(project), CANDIDATE)

        # The candidate made one usable outcome for $3; production landed both for $8.
        assert line.candidate_cost.usd_per_outcome == 3.0
        assert line.incumbent_cost.usd_per_outcome == 4.0

    @pytest.mark.asyncio
    async def test_the_json_names_the_figure_per_outcome(self, project):
        seed_scored_cell(project, cost_usd=1.0)

        [line] = (await _report(project)).to_dict()['lines']

        assert line['candidate_cost']['usd_per_outcome'] == 1.0
        assert 'usd_per_usable' not in line['candidate_cost']


class TestCostBasis:
    @pytest.mark.asyncio
    async def test_each_basis_is_its_own_line_and_only_a_subscription_is_imputed(self, project):
        subscription = {'cost_basis': CostBasis.SUBSCRIPTION, 'cost_usd': 1.0}
        seed_scored_cell(project, **subscription, cost_credits=4.0)
        seed_scored_cell(project, **subscription, cost_credits=2.0)
        seed_scored_cell(project, cost_basis=CostBasis.METERED, cost_usd=1.0)

        report = await _report(project)
        imputed = _line(report, CANDIDATE, CostBasis.SUBSCRIPTION)
        metered = _line(report, CANDIDATE, CostBasis.METERED)

        assert (len(report.lines), imputed.pairs, metered.pairs) == (2, 2, 1)
        assert imputed.candidate_cost.usd_imputed is True
        assert imputed.candidate_cost.credits_per_outcome == 3.0
        assert metered.candidate_cost.usd_imputed is False
        assert metered.candidate_cost.credits_per_outcome is None
        for line in report.lines:
            incumbent = line.incumbent_cost
            assert incumbent.cost_basis is CostBasis.METERED
            assert (incumbent.usd_imputed, incumbent.credits_per_outcome) == (False, None)


class TestUnderpowered:
    @pytest.mark.asyncio
    @pytest.mark.parametrize(('n_min', 'underpowered'), [(5, True), (4, False)])
    async def test_a_line_below_n_min_pairs_is_tagged(self, project, n_min, underpowered):
        for _ in range(4):
            seed_scored_cell(project)

        line = _line(await _report(project, n_min=n_min), CANDIDATE)

        assert (LineTag.UNDERPOWERED in line.tags) is underpowered


@pytest.mark.asyncio
async def test_terminal_kinds_split_every_readable_settled_cell(project):
    seed_scored_cell(project)
    seed_scored_cell(project, metrics={'terminal_kind': 'planned'})
    seed_scored_cell(project, reference_kind=ReferenceKind.NONE, metrics={'terminal_kind': 'planned'})

    line = _line(await _report(project), CANDIDATE)

    assert line.terminal_kinds == (('planned', 2), ('unmeasured', 1))


class TestResultMissing:
    @pytest.mark.asyncio
    async def test_an_unreadable_result_marks_its_line_and_the_report_incomplete(self, project):
        deleted = seed_scored_cell(project)
        assert deleted.result_path is not None
        deleted.result_path.unlink()
        pathless = seed_cell(project.store)
        corrupt = seed_scored_cell(project)
        assert corrupt.result_path is not None
        corrupt.result_path.write_text('{"task_id": ')
        seed_scored_cell(project)
        seed_scored_cell(project, candidate=OTHER_CANDIDATE)

        report = await _report(project)
        line = _line(report, CANDIDATE)

        missing = {gap.cell_id: gap for gap in line.result_missing}
        assert set(missing) == {deleted.cell_id, pathless.cell_id, corrupt.cell_id}
        assert missing[deleted.cell_id].result_path == deleted.result_path
        assert missing[deleted.cell_id].task_id == deleted.task_id
        assert missing[pathless.cell_id].result_path is None
        assert all(gap.detail.strip() for gap in line.result_missing)
        assert LineTag.RESULT_MISSING in line.tags
        assert (line.pairs, line.unpaired) == (1, 0)
        assert report.complete is False
        untouched = _line(report, OTHER_CANDIDATE)
        assert (untouched.result_missing, untouched.pairs) == ((), 1)
        assert LineTag.RESULT_MISSING not in untouched.tags

    @pytest.mark.asyncio
    async def test_a_result_whose_metrics_do_not_read_back_is_missing(self, project):
        cell = seed_scored_cell(project)
        assert cell.result_path is not None

        def unknown_reference_kind(raw: dict) -> dict:
            raw['metrics']['reference_kind'] = 'merged'
            return raw

        ResultStore(project.results_dir).rewrite(cell.result_path, unknown_reference_kind)

        report = await _report(project)

        [gap] = _line(report, CANDIDATE).result_missing
        assert (gap.cell_id, 'merged' in gap.detail) == (cell.cell_id, True)
        assert report.complete is False


@pytest.mark.asyncio
async def test_a_candidate_filter_reads_only_that_candidates_lines(project):
    seed_scored_cell(project)
    seed_scored_cell(project, candidate=OTHER_CANDIDATE)

    report = await _report(project, candidate=OTHER_CANDIDATE)

    assert [line.key.candidate for line in report.lines] == [OTHER_CANDIDATE]


@pytest.mark.asyncio
async def test_an_absent_runs_db_is_refused_and_not_created(tmp_path):
    db_path = runs_db(tmp_path / 'mistyped-project')

    with pytest.raises(RunsDbMissingError) as excinfo:
        await read_shadow_report(
            db_path, project_id=PROJECT_ID, shape=ShadowShape.IMPLEMENTER,
            candidate=None, n_min=12,
        )

    assert str(db_path) in str(excinfo.value)
    assert not db_path.parent.exists()


@pytest.mark.asyncio
async def test_a_shape_without_a_report_rule_is_refused_naming_the_supported_shapes(project):
    # The steward shape's view is steward_shadow_report.py; this report has no rule for it.
    with pytest.raises(UnsupportedShapeError, match=ShadowShape.IMPLEMENTER.value):
        await read_shadow_report(
            project.db_path, project_id=PROJECT_ID, shape=ShadowShape.STEWARD,
            candidate=None, n_min=12,
        )


@pytest.mark.asyncio
async def test_a_settled_row_with_an_incoherent_reference_is_refused_naming_the_cell(project):
    incoherent = seed_cell(project.store, reference_kind=ReferenceKind.LANDED, reference_sha=None)

    with pytest.raises(ValueError, match=incoherent.cell_id):
        await _report(project)


_N_MIN = 3


class TestRenderText:
    @pytest.mark.asyncio
    async def test_the_table_header_is_exactly_the_contracted_columns(self, project):
        seed_two_lines(project)

        text = await rendered(project, n_min=_N_MIN)

        assert table_header(text) == CONTRACTED_COLUMNS

    @pytest.mark.asyncio
    async def test_the_preamble_names_the_store_shape_and_n_min_basis(self, project):
        seed_two_lines(project)

        text = await rendered(project, n_min=_N_MIN)
        preamble = text.split('\n\n')[0]

        for fact in (PROJECT_ID, str(project.db_path), 'implementer', f'n_min {_N_MIN}'):
            assert fact in preamble
        assert 'provisional' in preamble
        assert 'not a power calculation' in preamble

    @pytest.mark.asyncio
    async def test_an_underpowered_line_prints_tagged_never_hidden(self, project):
        seed_two_lines(project)

        text = await rendered(project, n_min=_N_MIN)

        assert 'UNDERPOWERED' in table_row(text, OTHER_CANDIDATE)['tags']
        assert table_row(text, CANDIDATE)['tags'] == '-'

    @pytest.mark.asyncio
    async def test_only_an_imputed_dollar_figure_is_tagged_imputed(self, project):
        seed_two_lines(project)

        text = await rendered(project, n_min=_N_MIN)

        assert 'imputed' in table_row(text, OTHER_CANDIDATE)['$/usable cand']
        assert 'imputed' not in table_row(text, CANDIDATE)['$/usable cand']
        assert all('imputed' not in row['$/usable inc'] for row in table_rows(text))

    @pytest.mark.asyncio
    async def test_a_figure_that_does_not_exist_prints_a_dash(self, project):
        seed_two_lines(project)

        text = await rendered(project, n_min=_N_MIN)

        assert table_row(text, CANDIDATE)['credits/usable cand'] == '-'
        assert {row['credits/usable inc'] for row in table_rows(text)} == {'-'}
        assert table_row(text, OTHER_CANDIDATE)['credits/usable cand'] != '-'

    @pytest.mark.asyncio
    async def test_a_missing_result_is_tagged_and_named_and_the_report_says_incomplete(
        self, project,
    ):
        gone = seed_two_lines(project)
        assert gone.result_path is not None
        gone.result_path.unlink()

        text = await rendered(project, n_min=_N_MIN)

        assert 'result_missing' in table_row(text, CANDIDATE)['tags']
        [detail] = [line for line in text.splitlines() if line.startswith('result_missing:')]
        for fact in (gone.cell_id, gone.task_id, str(gone.result_path)):
            assert fact in detail
        assert text.rstrip().splitlines()[-1].startswith('INCOMPLETE')

    @pytest.mark.asyncio
    async def test_a_report_with_no_lines_says_so(self, project):
        text = await rendered(project)

        assert 'no shadow cells match' in text
        assert 'INCOMPLETE' not in text


_LINE_KEYS = {
    'shape', 'candidate', 'incumbent', 'cost_basis', 'pairs', 'unpaired', 'unreviewed',
    'cap_excluded', 'stuck', 'expired', 'failed', 'lost_to_restarts', 'rerun', 'abandoned_cost_usd',
    'abandoned_cost_credits', 'primary_outcome', 'candidate_cost', 'incumbent_cost',
    'terminal_kind', 'leg_one_ended', 'tags', 'result_missing', 'landed_tests', 'landed_tests_unreadable',
    'all_settled', 'iterations_per_step', 'active_secs', 'waited_secs', 'strata',
}
_COST_KEYS = {'usd_per_outcome', 'usd_imputed', 'credits_per_outcome', 'cost_basis'}


class TestToDict:
    @pytest.mark.asyncio
    async def test_the_json_form_carries_every_contracted_field(self, project):
        seed_two_lines(project)

        payload = json.loads(json.dumps((await _report(project, n_min=_N_MIN)).to_dict()))

        assert {'project_id', 'shape', 'n_min', 'complete', 'lines'} <= set(payload)
        assert (payload['project_id'], payload['shape']) == (PROJECT_ID, 'implementer')
        assert (payload['n_min'], payload['complete']) == (_N_MIN, True)
        for line in payload['lines']:
            assert set(line) == _LINE_KEYS
            assert set(line['primary_outcome']) == {
                'name', 'n', 'mean_difference', 'ci95_low', 'ci95_high', 'variance',
            }
            assert line['primary_outcome']['name'] == 'usable'
            assert set(line['candidate_cost']) == _COST_KEYS
            assert set(line['incumbent_cost']) == _COST_KEYS
            assert line['incumbent'] == INCUMBENT
            assert line['incumbent_cost']['cost_basis'] == 'metered'
        imputed = [line for line in payload['lines'] if line['candidate'] == OTHER_CANDIDATE]
        assert [line['candidate_cost']['usd_imputed'] for line in imputed] == [True]
        assert [line['cost_basis'] for line in imputed] == ['subscription']

    @pytest.mark.asyncio
    async def test_a_missing_result_appears_in_the_json_and_marks_it_incomplete(self, project):
        gone = seed_two_lines(project)
        assert gone.result_path is not None
        gone.result_path.unlink()

        payload = json.loads(json.dumps((await _report(project, n_min=_N_MIN)).to_dict()))

        assert payload['complete'] is False
        [line] = [line for line in payload['lines'] if line['candidate'] == CANDIDATE]
        [gap] = line['result_missing']
        assert (gap['cell_id'], gap['task_id']) == (gone.cell_id, gone.task_id)
        assert gap['result_path'] == str(gone.result_path)
        assert gap['detail']
        assert 'result_missing' in line['tags']

    @pytest.mark.asyncio
    async def test_the_json_lines_and_the_table_rows_are_the_same_rows(self, project):
        gone = seed_two_lines(project)
        assert gone.result_path is not None
        gone.result_path.unlink()
        report = await _report(project, n_min=_N_MIN)

        from_json = [
            (line['candidate'], line['incumbent'], line['pairs'], line['tags'])
            for line in report.to_dict()['lines']
        ]
        from_text = [
            (row['candidate'], row['incumbent'], int(row['pairs']),
             [] if row['tags'] == '-' else row['tags'].split(','))
            for row in table_rows(await rendered(project, n_min=_N_MIN))
        ]
        assert from_json == from_text

    @pytest.mark.asyncio
    async def test_each_line_carries_its_all_settled_counts(self, project):
        _seed_all_settled_mix(project)

        payload = json.loads(json.dumps((await _report(project)).to_dict()))

        [line] = payload['lines']
        assert line['all_settled'] == {'settled': 8, 'unreviewed': 2, 'usable': 4, 'usable_rate': 4 / 6}


async def _consequence_report(project: SeededProject, *, n_min: int = 12) -> ShadowReport:
    return await read_shadow_report(
        project.db_path,
        project_id=PROJECT_ID,
        shape=ShadowShape.ARCHITECT_CONSEQUENCE,
        candidate=None,
        n_min=n_min,
    )


class TestArchitectConsequence:
    """Leg-2 pairs scored as implementer cells; the terminal_kind split over leg 1."""

    @pytest_asyncio.fixture
    async def seeded(self, project):
        landed_usable = seed_consequence_chain(project, terminal_kind='planned')
        landed_unusable = seed_consequence_chain(
            project, terminal_kind='planned', leg_two_metrics={'tests_pass': False},
        )
        seed_consequence_chain(
            project, terminal_kind='planned', leg_two_reference=ReferenceKind.NONE,
        )
        seed_consequence_chain(project, terminal_kind='already_done', with_leg_two=False)
        seed_consequence_chain(
            project, terminal_kind='already_done', with_leg_two=False,
            candidate=OTHER_CANDIDATE,
        )
        for chain, spend in ((landed_usable, 4.0), (landed_unusable, 6.0)):
            assert chain.leg_two is not None
            await seed_production_cost(
                project.db_path, PROJECT_ID, chain.leg_two.task_id, spend, _AFTER_OPEN,
            )
            await seed_production_cost(
                project.db_path, PROJECT_ID, chain.leg_two.task_id, 100.0,
                OPENED_AT - timedelta(hours=1),
            )
        return project

    @pytest.mark.asyncio
    async def test_one_line_per_candidate_keyed_with_the_consequence_shape(self, seeded):
        report = await _consequence_report(seeded)

        assert sorted(line.key.candidate for line in report.lines) == sorted(
            [CANDIDATE, OTHER_CANDIDATE]
        )
        assert {line.key.shape for line in report.lines} == {ShadowShape.ARCHITECT_CONSEQUENCE}

    @pytest.mark.asyncio
    async def test_pairs_and_costs_come_from_leg_two_scored_as_an_implementer_cell(self, seeded):
        line = _line(await _consequence_report(seeded), CANDIDATE)

        assert (line.pairs, line.unpaired) == (2, 1)
        assert (line.primary.n, line.primary.mean) == (2, -0.5)
        assert line.incumbent_cost.usd_per_outcome == 5.0

    @pytest.mark.asyncio
    async def test_the_terminal_kind_split_is_over_the_leg_one_population(self, seeded):
        line = _line(await _consequence_report(seeded), CANDIDATE)

        assert line.terminal_kinds == (('already_done', 1), ('planned', 3))

    @pytest.mark.asyncio
    async def test_a_decline_only_candidate_still_gets_an_underpowered_line(self, seeded):
        line = _line(await _consequence_report(seeded), OTHER_CANDIDATE)

        assert (line.pairs, line.unpaired) == (0, 0)
        assert line.terminal_kinds == (('already_done', 1),)
        assert LineTag.UNDERPOWERED in line.tags

    @pytest.mark.asyncio
    async def test_leg_one_cells_that_never_settled_are_counted_on_the_line(self, project):
        failed, capped, expired = (
            ShadowCellState.FAILED, ShadowCellState.CAP_EXCLUDED, ShadowCellState.EXPIRED,
        )
        for state in (failed, failed, capped, expired, ShadowCellState.RUNNING):
            seed_cell(project.store, shape=ShadowShape.ARCHITECT, state=state)

        report = await _consequence_report(project)

        line = _line(report, CANDIDATE)
        assert line.leg_one_ended == ((capped, 1), (expired, 1), (failed, 2))
        assert (line.cap_excluded, line.expired, line.failed) == (0, 0, 0)
        assert table_row(await rendered(project, shape=ShadowShape.ARCHITECT_CONSEQUENCE), CANDIDATE)['terminal_kind'] == (
            'leg1_cap_excluded:1,leg1_expired:1,leg1_failed:2'
        )
        [payload] = json.loads(json.dumps(report.to_dict()))['lines']
        assert payload['leg_one_ended'] == {'cap_excluded': 1, 'expired': 1, 'failed': 2}

    @pytest.mark.asyncio
    async def test_a_leg_one_cell_excluded_as_stuck_is_counted_as_stuck(self, project):
        seed_cell(
            project.store, shape=ShadowShape.ARCHITECT, state=ShadowCellState.CAP_EXCLUDED,
            reason=CellEndReason.STUCK.value,
        )
        seed_cell(project.store, shape=ShadowShape.ARCHITECT, state=ShadowCellState.CAP_EXCLUDED)

        report = await _consequence_report(project)

        line = _line(report, CANDIDATE)
        assert line.leg_one_ended == (('cap_excluded', 1), ('stuck', 1))
        assert (line.cap_excluded, line.stuck) == (0, 0)
        assert table_row(await rendered(project, shape=ShadowShape.ARCHITECT_CONSEQUENCE), CANDIDATE)['terminal_kind'] == (
            'leg1_cap_excluded:1,leg1_stuck:1'
        )
        [payload] = json.loads(json.dumps(report.to_dict()))['lines']
        assert payload['leg_one_ended'] == {'cap_excluded': 1, 'stuck': 1}

    @pytest.mark.asyncio
    async def test_an_unreadable_leg_one_result_is_missing_on_its_line(self, project):
        chain = seed_consequence_chain(project, terminal_kind='planned')
        assert chain.leg_one.result_path is not None
        chain.leg_one.result_path.unlink()

        report = await _consequence_report(project)

        [gap] = _line(report, CANDIDATE).result_missing
        assert gap.cell_id == chain.leg_one.cell_id
        assert report.complete is False

    @pytest.mark.asyncio
    async def test_a_leg_two_whose_parent_is_no_architect_cell_is_refused_naming_both(
        self, project,
    ):
        stranger = seed_scored_cell(project)
        orphan = seed_scored_cell(
            project,
            shape=ShadowShape.ARCHITECT_CONSEQUENCE,
            task_id=stranger.task_id,
            parent_cell_id=stranger.cell_id,
        )

        with pytest.raises(ValueError) as excinfo:
            await _consequence_report(project)

        assert orphan.cell_id in str(excinfo.value)
        assert stranger.cell_id in str(excinfo.value)

    @pytest.mark.asyncio
    async def test_the_text_and_json_forms_carry_the_consequence_line(self, seeded):
        report = await _consequence_report(seeded)

        row = table_row(await rendered(seeded, shape=ShadowShape.ARCHITECT_CONSEQUENCE), CANDIDATE)
        payload = json.loads(json.dumps(report.to_dict()))

        assert row['shape'] == 'architect-consequence'
        assert row['pairs'] == '2'
        assert row['terminal_kind'] == 'already_done:1,planned:3'
        assert payload['shape'] == 'architect-consequence'
        [line] = [line for line in payload['lines'] if line['candidate'] == CANDIDATE]
        assert line['terminal_kind'] == {'already_done': 1, 'planned': 3}
        assert line['primary_outcome']['name'] == 'usable'


class TestEndToEnd:
    """An end-to-end line is scored as the implementer shape, costed as whole-run dollars per done."""

    @pytest.mark.asyncio
    async def test_a_landed_usable_cell_pairs_against_productions_whole_run_spend(self, project):
        cell = seed_scored_cell(project, shape=ShadowShape.END_TO_END, cost_usd=7.5)
        for role, spend in (('architect', 2.0), ('implementer', 3.0)):
            await seed_production_cost(
                project.db_path, PROJECT_ID, cell.task_id, spend, _AFTER_OPEN, role=role,
            )
        await seed_production_cost(
            project.db_path, PROJECT_ID, cell.task_id, 100.0, OPENED_AT - timedelta(hours=1),
            role='architect',
        )

        report = await read_shadow_report(
            project.db_path, project_id=PROJECT_ID, shape=ShadowShape.END_TO_END,
            candidate=None, n_min=12,
        )

        [line] = report.lines
        assert line.key.shape is ShadowShape.END_TO_END
        assert line.pairs == 1
        assert line.to_dict()['primary_outcome']['name'] == 'usable'
        assert line.candidate_cost.usd_per_outcome == 7.5
        assert line.incumbent_cost.usd_per_outcome == 5.0

    @pytest.mark.asyncio
    async def test_a_cell_with_no_landed_reference_is_unpaired(self, project):
        seed_scored_cell(project, shape=ShadowShape.END_TO_END, reference_kind=ReferenceKind.NONE)

        report = await read_shadow_report(
            project.db_path, project_id=PROJECT_ID, shape=ShadowShape.END_TO_END,
            candidate=None, n_min=12,
        )

        [line] = report.lines
        assert (line.pairs, line.unpaired) == (0, 1)


_LANDED_COLUMN = 'landed unmod/adapt/np/fail'


def _seed_landed_line(project: SeededProject) -> list[ArmRecord]:
    """Two paired CANDIDATE cells with landed-test records, an unreviewed one with a record, and a bare OTHER_CANDIDATE cell."""
    first, second = (seed_tipped_cell(project) for _ in range(2))
    records = [
        write_landed_record(first, passing_landed_test('test_mul'), failing_landed_test('test_div')),
        write_landed_record(second, passing_landed_test('test_mul'), not_portable_landed_test('test_table')),
    ]
    unreviewed = seed_tipped_cell(project, metrics=UNREVIEWED_METRICS)
    write_landed_record(unreviewed, failing_landed_test('test_mul'))
    seed_scored_cell(project, candidate=OTHER_CANDIDATE)
    return records


class TestLandedTests:
    @pytest.mark.asyncio
    async def test_a_line_carries_the_landed_test_shares_of_its_paired_cells_only(self, project):
        records = _seed_landed_line(project)

        line = _line(await _report(project, n_min=_N_MIN), CANDIDATE)

        assert line.landed_tests == line_shares(records)
        assert line.landed_tests is not None
        assert (line.landed_tests.tests, line.landed_tests.pass_unmodified) == (4, 0.5)

    @pytest.mark.asyncio
    async def test_a_line_whose_cells_have_no_record_carries_none(self, project):
        _seed_landed_line(project)

        line = _line(await _report(project, n_min=_N_MIN), OTHER_CANDIDATE)

        assert line.landed_tests is None

    @pytest.mark.asyncio
    async def test_the_json_form_carries_a_landed_tests_block_per_line(self, project):
        records = _seed_landed_line(project)

        payload = json.loads(json.dumps((await _report(project, n_min=_N_MIN)).to_dict()))

        by_candidate = {line['candidate']: line for line in payload['lines']}
        assert by_candidate[CANDIDATE]['landed_tests'] == json.loads(json.dumps(line_shares(records).to_dict()))
        assert by_candidate[OTHER_CANDIDATE]['landed_tests'] is None

    @pytest.mark.asyncio
    async def test_the_table_prints_the_unmod_adapt_np_fail_shares_or_a_dash(self, project):
        _seed_landed_line(project)

        text = await rendered(project, n_min=_N_MIN)

        assert table_row(text, CANDIDATE)[_LANDED_COLUMN] == '50.0%/50.0%/25.0%/25.0%'
        assert table_row(text, OTHER_CANDIDATE)[_LANDED_COLUMN] == '-'

    @pytest.mark.asyncio
    async def test_an_unreadable_record_is_a_visible_gap_on_its_line_not_a_traceback(self, project):
        _seed_landed_line(project)
        broken = seed_tipped_cell(project)
        assert broken.result_path is not None
        landed_tests_path(broken.result_path).write_text('{"tests": []}', encoding='utf-8')

        report = await _report(project, n_min=_N_MIN)
        text = await rendered(project, n_min=_N_MIN)

        line = _line(report, CANDIDATE)
        assert line.landed_tests is None
        assert [gap.cell_id for gap in line.landed_tests_unreadable] == [broken.cell_id]
        assert 'landed_tests_unreadable' in [tag.value for tag in line.tags]
        assert table_row(text, CANDIDATE)[_LANDED_COLUMN] == '?'
        assert f'landed_tests_unreadable: cell {broken.cell_id}' in text
        payload = {line['candidate']: line for line in json.loads(json.dumps(report.to_dict()))['lines']}
        assert [gap['cell_id'] for gap in payload[CANDIDATE]['landed_tests_unreadable']] == [broken.cell_id]


def _seed_all_settled_mix(project: SeededProject, candidate: str = CANDIDATE) -> None:
    """Four landed and four unlanded settled cells across C4's verdicts, plus four that never settled."""
    for reference_kind, not_usable in (
        (ReferenceKind.LANDED, BLOCKED_REVIEW_METRICS), (ReferenceKind.NONE, {'tests_pass': False}),
    ):
        for metrics in (None, None, not_usable, UNREVIEWED_METRICS):
            seed_scored_cell(project, metrics=metrics, reference_kind=reference_kind, candidate=candidate)
    for state in (
        ShadowCellState.EXPIRED, ShadowCellState.FAILED, ShadowCellState.CAP_EXCLUDED,
        ShadowCellState.AWAITING_REFERENCE,
    ):
        seed_cell(project.store, state=state, candidate=candidate)


class TestAllSettled:
    """Usable over every readable settled cell, referenced or not, beside the paired line."""

    @pytest.mark.asyncio
    async def test_every_settled_cell_counts_by_its_verdict_and_the_paired_line_is_unchanged(self, project):
        _seed_all_settled_mix(project)

        line = _line(await _report(project), CANDIDATE)

        everything = line.all_settled
        assert (everything.settled, everything.unreviewed, everything.usable) == (8, 2, 4)
        assert everything.rate == pytest.approx(4 / 6)
        assert everything.unreviewed == line.unreviewed
        assert (line.primary.n, line.unpaired) == (3, 3)
        assert line.primary.mean == pytest.approx(-1 / 3)

    @pytest.mark.asyncio
    async def test_a_settled_cell_with_no_readable_result_is_not_counted(self, project):
        seed_scored_cell(project)
        gone = seed_scored_cell(project)
        assert gone.result_path is not None
        gone.result_path.unlink()

        line = _line(await _report(project), CANDIDATE)

        assert [gap.cell_id for gap in line.result_missing] == [gone.cell_id]
        assert (line.all_settled.settled, line.all_settled.usable) == (1, 1)

    @pytest.mark.parametrize('seeded', ['nothing_settled', 'all_unreviewed'])
    @pytest.mark.asyncio
    async def test_a_line_with_nothing_decided_has_no_rate(self, project, seeded):
        if seeded == 'nothing_settled':
            seed_cell(project.store, state=ShadowCellState.EXPIRED)
            expected = (0, 0, 0)
        else:
            seed_scored_cell(project, metrics=UNREVIEWED_METRICS)
            seed_scored_cell(project, metrics=UNREVIEWED_METRICS, reference_kind=ReferenceKind.NONE)
            expected = (2, 2, 0)

        everything = _line(await _report(project), CANDIDATE).all_settled

        assert (everything.settled, everything.unreviewed, everything.usable) == expected
        assert everything.rate is None

    @pytest.mark.asyncio
    async def test_the_section_follows_the_paired_table_one_row_per_line(self, project):
        _seed_all_settled_mix(project)
        seed_scored_cell(project, metrics=UNREVIEWED_METRICS, candidate=OTHER_CANDIDATE)
        report = await _report(project)

        text = await rendered(project)

        assert table_header(text) == CONTRACTED_COLUMNS
        lines = text.splitlines()
        title = lines.index(ALL_SETTLED_TITLE)
        assert title > lines.index(_paired_header_line(lines))
        assert tuple(lines[title + 1].split()) == ALL_SETTLED_COLUMNS
        rows = all_settled_rows(text)
        assert [row['candidate'] for row in rows] == [line.key.candidate for line in report.lines]
        by_candidate = {row['candidate']: row for row in rows}
        assert by_candidate[CANDIDATE]['usable/decided'] == '0.67'
        assert by_candidate[OTHER_CANDIDATE]['usable/decided'] == '-'
        from_json = [
            (line['candidate'], line['all_settled']['settled'], line['all_settled']['usable'])
            for line in report.to_dict()['lines']
        ]
        assert from_json == [(row['candidate'], int(row['settled']), int(row['usable'])) for row in rows]

    @pytest.mark.asyncio
    async def test_a_consequence_line_counts_its_leg_two_cells(self, project):
        seed_consequence_chain(project, terminal_kind='planned')
        seed_consequence_chain(project, terminal_kind='planned', leg_two_metrics={'tests_pass': False})
        seed_consequence_chain(project, terminal_kind='planned', leg_two_reference=ReferenceKind.NONE)
        seed_consequence_chain(project, terminal_kind='already_done', with_leg_two=False)

        everything = _line(await _consequence_report(project), CANDIDATE).all_settled

        assert (everything.settled, everything.unreviewed, everything.usable) == (3, 0, 2)


def _paired_header_line(lines: list[str]) -> str:
    [header] = [line for line in lines if line.startswith('shape ')]
    return header


# ---------------------------------------------------------------------------
# The side-by-side judging section (task 11771): stored judgements beside the
# candidates' results, appended after the all-settled section.
# ---------------------------------------------------------------------------

_JUDGED_TASKS = ('6101', '6102', '6103')


def _seed_judgeable(project: SeededProject) -> list[tuple[ShadowCell, dict[str, ShadowCell]]]:
    """Two candidates and the control, as settled implementer cells, on three tasks."""
    return [seed_judged_task(project, task_id) for task_id in _JUDGED_TASKS]


def _judge(seeded: list[tuple[ShadowCell, dict[str, ShadowCell]]]) -> list[PairJudgement]:
    """Store a judgement beside each candidate's result.

    Opus picks CANDIDATE's change and sol calls it a tie; both judges pick the
    control over OTHER_CANDIDATE.
    """
    records = []
    for control, arms in seeded:
        records.append(write_judgement(
            arms[CANDIDATE], control, seat(arms[CANDIDATE], JudgeName.OPUS, Side.CANDIDATE),
            seat(arms[CANDIDATE], JudgeName.SOL, Side.TIE),
        ))
        records.append(write_judgement(
            arms[OTHER_CANDIDATE], control, seat(arms[OTHER_CANDIDATE], JudgeName.OPUS, Side.CONTROL),
            seat(arms[OTHER_CANDIDATE], JudgeName.SOL, Side.CONTROL),
        ))
    return records


def _judged_store(project: SeededProject) -> list[PairJudgement]:
    return _judge(_seed_judgeable(project))


@pytest.mark.asyncio
async def test_the_implementer_report_prints_each_candidates_judge_tallies_and_agreement(project):
    seeded = _seed_judgeable(project)
    before = await rendered(project)
    _judge(seeded)

    text = await rendered(project)

    assert JUDGING_TITLE in text
    rows = judging_rows(text)
    assert (rows[CANDIDATE]['opus W/L/T/U'], rows[CANDIDATE]['sol W/L/T/U']) == ('3/0/0/0', '0/0/3/0')
    assert rows[CANDIDATE]['agree'] == '0/3 (0%)'
    assert (rows[OTHER_CANDIDATE]['opus W/L/T/U'], rows[OTHER_CANDIDATE]['sol W/L/T/U']) == ('0/3/0/0', '0/3/0/0')
    assert rows[OTHER_CANDIDATE]['agree'] == '3/3 (100%)'
    assert table_rows(text) == table_rows(before)
    assert all_settled_rows(text) == all_settled_rows(before)


@pytest.mark.asyncio
async def test_the_report_dict_carries_the_judging_report(project):
    records = _judged_store(project)

    report = await _report(project)

    assert json.loads(json.dumps(report.to_dict()))['judging'] == json.loads(
        json.dumps(build_judging_report(records).to_dict()),
    )


@pytest.mark.asyncio
async def test_a_store_without_judgements_renders_no_judging_section(project):
    _seed_judgeable(project)

    report = await _report(project)

    assert report.judging is None
    assert report.to_dict()['judging'] is None
    assert JUDGING_TITLE not in await rendered(project)


@pytest.mark.asyncio
async def test_an_unreadable_judgement_is_listed_and_leaves_the_c5_lines_alone(project):
    records = _judged_store(project)
    complete_before = (await _report(project)).complete
    [broken] = [cell for cell in project.store.find_shadow_cells(ShadowCellQuery(PROJECT_ID))
                if cell.cell_id == records[0].candidate_cell_id]
    judgements_path(broken.result_path).write_text('{not json')

    report = await _report(project)
    text = await rendered(project)

    judging = text[text.index(JUDGING_TITLE):]
    assert broken.cell_id in judging and str(judgements_path(broken.result_path)) in judging
    assert report.judging is not None and not report.judging.complete
    assert report.complete is complete_before is True


class TestPairVariance:
    @pytest.mark.asyncio
    async def test_the_primary_difference_carries_the_observed_pair_variance(self, project):
        for _ in range(3):
            seed_scored_cell(project)
        seed_scored_cell(project, metrics=BLOCKED_REVIEW_METRICS)

        report = await _report(project)
        line = _line(report, CANDIDATE)

        assert line.primary.variance == statistics.variance([0.0, 0.0, 0.0, -1.0])
        [payload] = report.to_dict()['lines']
        assert payload['primary_outcome']['variance'] == line.primary.variance
        assert table_row(await rendered(project), CANDIDATE)['pair var'] == '0.250'

    @pytest.mark.asyncio
    async def test_below_two_pairs_the_variance_prints_a_dash(self, project):
        seed_scored_cell(project)

        report = await _report(project)

        assert _line(report, CANDIDATE).primary.variance is None
        assert table_row(await rendered(project), CANDIDATE)['pair var'] == '-'


class TestIterationsPerStep:
    @pytest.mark.asyncio
    async def test_iterations_per_step_is_a_ratio_of_sums_over_cells_with_a_plan(self, project):
        seed_scored_cell(project, metrics={'iterations': 3, 'plan_steps': 3})
        seed_scored_cell(project, metrics={'iterations': 4, 'plan_steps': 2})
        seed_scored_cell(project, metrics={'iterations': 9, 'plan_steps': 0})

        report = await _report(project)
        figure = _line(report, CANDIDATE).iterations_per_step

        assert figure is not None
        assert (figure.cells, figure.ratio, figure.max) == (2, 7 / 5, 2.0)
        [payload] = report.to_dict()['lines']
        assert payload['iterations_per_step'] == {'cells': 2, 'ratio': 7 / 5, 'max': 2.0}
        cell = table_row(await rendered(project), CANDIDATE)['iter/step']
        assert '1.40' in cell and '2.00' in cell

    @pytest.mark.asyncio
    async def test_a_line_with_no_planned_cell_has_no_figure(self, project):
        seed_scored_cell(project)

        report = await _report(project)

        assert _line(report, CANDIDATE).iterations_per_step is None
        assert report.to_dict()['lines'][0]['iterations_per_step'] is None
        assert table_row(await rendered(project), CANDIDATE)['iter/step'] == '-'

    @pytest.mark.asyncio
    async def test_each_harness_variant_is_its_own_line_without_parsing_its_name(self, project):
        seed_scored_cell(project, candidate='impl-x', metrics={'iterations': 6, 'plan_steps': 2})
        seed_scored_cell(
            project, candidate='impl-x@one-step', metrics={'iterations': 2, 'plan_steps': 2},
        )

        report = await _report(project)
        whole = _line(report, 'impl-x').iterations_per_step
        one_step = _line(report, 'impl-x@one-step').iterations_per_step

        assert whole is not None and one_step is not None
        assert (whole.ratio, one_step.ratio) == (3.0, 1.0)


class TestCellTime:
    @pytest.mark.asyncio
    async def test_active_and_waited_means_leave_out_cells_that_recorded_none(self, project):
        seed_scored_cell(project, metrics={'active_secs': 600.0, 'waited_secs': 60.0})
        seed_scored_cell(project, metrics={'active_secs': 1200.0})
        seed_scored_cell(project)

        report = await _report(project)
        line = _line(report, CANDIDATE)

        assert (line.active_time.mean, line.active_time.cells) == (900.0, 2)
        assert (line.waited_time.mean, line.waited_time.cells) == (60.0, 1)
        [payload] = report.to_dict()['lines']
        assert payload['active_secs'] == {'mean': 900.0, 'cells': 2}
        assert payload['waited_secs'] == {'mean': 60.0, 'cells': 1}
        row = table_row(await rendered(project), CANDIDATE)
        assert row['active min'].startswith('15.0')
        assert row['waited min'].startswith('1.0')

    @pytest.mark.asyncio
    async def test_no_recorded_time_prints_a_dash(self, project):
        seed_scored_cell(project)

        report = await _report(project)
        line = _line(report, CANDIDATE)

        assert (line.active_time.mean, line.active_time.cells) == (None, 0)
        row = table_row(await rendered(project), CANDIDATE)
        assert (row['active min'], row['waited min']) == ('-', '-')

    @pytest.mark.asyncio
    async def test_time_columns_come_after_the_cost_columns(self, project):
        seed_scored_cell(project)

        header = table_header(await rendered(project))

        assert header.index('active min') > header.index('credits/usable inc')
        assert header.index('waited min') > header.index('active min')


class TestControlTag:
    @pytest.mark.asyncio
    async def test_only_the_control_line_is_tagged_control(self, project):
        seed_scored_cell(project, candidate='ctl')
        seed_scored_cell(project, candidate=CANDIDATE)

        report = await _report(project, control='ctl')

        assert LineTag.CONTROL in _line(report, 'ctl').tags
        assert LineTag.CONTROL not in _line(report, CANDIDATE).tags
        tags = {line['candidate']: line['tags'] for line in report.to_dict()['lines']}
        assert 'CONTROL' in tags['ctl']
        assert 'CONTROL' not in tags[CANDIDATE]
        assert report.control == 'ctl'

    @pytest.mark.asyncio
    async def test_without_a_control_no_line_is_tagged(self, project):
        seed_scored_cell(project, candidate='ctl')

        report = await _report(project)

        assert LineTag.CONTROL not in _line(report, 'ctl').tags


async def _architect_report(
    project: SeededProject, *, n_min: int = 12, control: str | None = None,
) -> ShadowReport:
    return await read_shadow_report(
        project.db_path, project_id=PROJECT_ID, shape=ShadowShape.ARCHITECT,
        candidate=None, n_min=n_min, control=control,
    )


def _architect_line(report: ShadowReport, candidate: str, cost_basis: CostBasis = CostBasis.METERED):
    [line] = [
        line for line in report.architect_lines
        if (line.key.candidate, line.key.cost_basis) == (candidate, cost_basis)
    ]
    return line


_ARCHITECT_KEYS = {
    'shape', 'candidate', 'incumbent', 'cost_basis', 'pairs', 'unpaired', 'cap_excluded', 'stuck',
    'expired', 'failed', 'lost_to_restarts', 'rerun', 'abandoned_cost_usd', 'abandoned_cost_credits',
    'primary_outcome', 'plan_quality', 'candidate_cost', 'terminal_kind', 'tags', 'result_missing',
    'strata',
}


class TestArchitect:
    """The architect shape (leg 1): planned is its outcome, plan_quality secondary, no production cost."""

    @pytest.mark.asyncio
    async def test_one_architect_line_per_line_key_and_no_usable_lines(self, project):
        seed_architect_cell(project, terminal_kind='planned', plan_steps=3)
        seed_architect_cell(project, terminal_kind='planned', plan_steps=3, candidate=OTHER_CANDIDATE)

        report = await _architect_report(project)

        assert report.lines == ()
        assert [line.key.candidate for line in report.architect_lines] == sorted(
            [CANDIDATE, OTHER_CANDIDATE],
        )
        assert {line.key.shape for line in report.architect_lines} == {ShadowShape.ARCHITECT}

    @pytest.mark.asyncio
    async def test_the_terminal_kind_split_is_over_its_own_cells_and_ended_cells_counted_apart(
        self, project,
    ):
        seed_architect_cell(project, terminal_kind='planned', plan_steps=3)
        seed_architect_cell(project, terminal_kind='planned', plan_steps=2)
        seed_architect_cell(project, terminal_kind='already_done', plan_steps=6)
        architect = {'shape': ShadowShape.ARCHITECT}
        seed_cell(project.store, state=ShadowCellState.CAP_EXCLUDED, **architect)
        seed_cell(
            project.store, state=ShadowCellState.CAP_EXCLUDED, reason=CellEndReason.STUCK.value,
            **architect,
        )
        seed_cell(project.store, state=ShadowCellState.EXPIRED, **architect)
        seed_cell(project.store, state=ShadowCellState.FAILED, **architect)
        seed_cell(
            project.store, state=ShadowCellState.FAILED, reason=LOST_TO_RESTARTS, **architect,
        )

        line = _architect_line(await _architect_report(project), CANDIDATE)

        assert line.terminal_kinds == (('already_done', 1), ('planned', 2))
        assert (line.cap_excluded, line.stuck, line.expired, line.failed, line.lost_to_restarts) == (
            1, 1, 1, 1, 1,
        )

    @pytest.mark.asyncio
    async def test_reruns_and_abandoned_spend_count_as_on_the_workflow_lines(self, project):
        seed_architect_cell(
            project, terminal_kind='planned', plan_steps=3, attempts=2,
            abandoned_cost_usd=None, abandoned_cost_credits=None,
        )
        seed_architect_cell(project, terminal_kind='planned', plan_steps=3)

        report = await _architect_report(project)
        line = _architect_line(report, CANDIDATE)

        assert (line.rerun, line.abandoned_cost_usd) == (1, None)
        assert architect_rows(await rendered(project, shape=ShadowShape.ARCHITECT))[0]['abandoned $'] == 'unmeasured'

    @pytest.mark.asyncio
    async def test_a_measured_abandoned_spend_is_summed_and_nothing_abandoned_prints_a_dash(
        self, project,
    ):
        seed_architect_cell(
            project, terminal_kind='planned', plan_steps=3, attempts=2, abandoned_cost_usd=1.5,
        )
        seed_architect_cell(
            project, terminal_kind='planned', plan_steps=3, candidate=OTHER_CANDIDATE,
        )

        report = await _architect_report(project)
        rows = {row['candidate']: row for row in architect_rows(await rendered(project, shape=ShadowShape.ARCHITECT))}

        assert _architect_line(report, CANDIDATE).abandoned_cost_usd == 1.5
        assert rows[CANDIDATE]['abandoned $'] == '1.50'
        assert rows[OTHER_CANDIDATE]['abandoned $'] == '-'

    @pytest.mark.asyncio
    async def test_planned_is_a_plan_left_standing_and_pairs_against_productions_plan(self, project):
        seed_architect_cell(project, terminal_kind='planned', plan_steps=3)
        seed_architect_cell(project, terminal_kind='planned', plan_steps=0)
        # A plan followed by a decline is a decline.
        seed_architect_cell(project, terminal_kind='declined', plan_steps=6)
        seed_architect_cell(
            project, terminal_kind='planned', plan_steps=3, reference_kind=ReferenceKind.NONE,
        )

        report = await _architect_report(project)
        line = _architect_line(report, CANDIDATE)

        assert (line.pairs, line.unpaired) == (3, 1)
        assert line.primary.mean == pytest.approx(-2 / 3)
        [payload] = report.to_dict()['architect_lines']
        assert payload['primary_outcome']['name'] == 'planned'
        assert 'unreviewed' not in payload

    @pytest.mark.asyncio
    async def test_plan_quality_is_the_mean_over_landed_reference_judged_cells(self, project):
        seed_architect_cell(project, terminal_kind='planned', plan_steps=3, plan_quality=0.8)
        seed_architect_cell(project, terminal_kind='planned', plan_steps=3, plan_quality=0.6)
        seed_architect_cell(
            project, terminal_kind='planned', plan_steps=3, plan_quality=0.1,
            metrics={'judged_without_reference': True},
        )
        seed_architect_cell(project, terminal_kind='declined')
        seed_architect_cell(
            project, terminal_kind='planned', plan_steps=3, plan_quality=0.9,
            reference_kind=ReferenceKind.NONE,
        )

        report = await _architect_report(project)
        line = _architect_line(report, CANDIDATE)

        assert line.plan_quality.n == 2
        assert line.plan_quality.mean == pytest.approx(0.7)
        [payload] = report.to_dict()['architect_lines']
        assert payload['plan_quality']['n'] == 2
        assert payload['plan_quality']['mean'] == pytest.approx(0.7)
        assert architect_rows(await rendered(project, shape=ShadowShape.ARCHITECT))[0]['plan_quality (n)'] == '0.70 (2)'

    @pytest.mark.asyncio
    async def test_the_candidate_is_costed_per_planned_outcome_and_production_not_at_all(
        self, project,
    ):
        seed_architect_cell(project, terminal_kind='planned', plan_steps=3, cost_usd=1.0)
        seed_architect_cell(project, terminal_kind='planned', plan_steps=3, cost_usd=2.0)
        seed_architect_cell(project, terminal_kind='declined', cost_usd=3.0)
        subscription = {'candidate': OTHER_CANDIDATE, 'cost_basis': CostBasis.SUBSCRIPTION}
        seed_architect_cell(
            project, terminal_kind='planned', plan_steps=3, cost_usd=0.5, cost_credits=4.0,
            **subscription,
        )

        report = await _architect_report(project)
        metered = _architect_line(report, CANDIDATE)
        imputed = _architect_line(report, OTHER_CANDIDATE, CostBasis.SUBSCRIPTION)

        assert metered.candidate_cost.usd_per_outcome == 3.0
        assert metered.candidate_cost.credits_per_outcome is None
        assert imputed.candidate_cost.credits_per_outcome == 4.0
        assert not hasattr(metered, 'incumbent_cost')
        assert all('incumbent_cost' not in line for line in report.to_dict()['architect_lines'])
        rows = {row['candidate']: row for row in architect_rows(await rendered(project, shape=ShadowShape.ARCHITECT))}
        assert rows[CANDIDATE]['$/planned cand'] == '3.00'
        assert rows[OTHER_CANDIDATE]['$/planned cand'] == '0.50 [imputed]'
        assert rows[OTHER_CANDIDATE]['credits/planned cand'] == '4.00'

    @pytest.mark.asyncio
    async def test_underpowered_and_control_tags(self, project):
        seed_architect_cell(project, terminal_kind='planned', plan_steps=3, candidate='ctl')
        seed_architect_cell(project, terminal_kind='planned', plan_steps=3)

        report = await _architect_report(project, n_min=2, control='ctl')

        assert _architect_line(report, 'ctl').tags == (LineTag.CONTROL, LineTag.UNDERPOWERED)
        assert _architect_line(report, CANDIDATE).tags == (LineTag.UNDERPOWERED,)

    @pytest.mark.asyncio
    async def test_the_json_form_carries_every_contracted_field(self, project):
        seed_architect_cell(project, terminal_kind='planned', plan_steps=3)
        seed_architect_cell(project, terminal_kind='planned', plan_steps=3)

        payload = json.loads(json.dumps((await _architect_report(project)).to_dict()))

        assert payload['shape'] == 'architect'
        assert payload['lines'] == []
        [line] = payload['architect_lines']
        assert set(line) == _ARCHITECT_KEYS
        assert set(line['primary_outcome']) == {
            'name', 'n', 'mean_difference', 'ci95_low', 'ci95_high', 'variance',
        }
        assert set(line['plan_quality']) == {'n', 'mean'}
        assert set(line['candidate_cost']) == _COST_KEYS

    @pytest.mark.asyncio
    async def test_the_text_renders_its_own_titled_section(self, project):
        seed_architect_cell(project, terminal_kind='planned', plan_steps=3)
        seed_architect_cell(project, terminal_kind='declined')

        text = await rendered(project, shape=ShadowShape.ARCHITECT)

        assert ARCHITECT_TITLE in text.splitlines()
        assert architect_header(text) == ARCHITECT_COLUMNS
        [row] = architect_rows(text)
        assert (row['candidate'], row['settled'], row['pairs']) == (CANDIDATE, '2', '2')
        assert row['terminal_kind'] == 'declined:1,planned:1'

    @pytest.mark.asyncio
    async def test_a_missing_architect_result_is_named_and_the_report_is_incomplete(self, project):
        gone = seed_architect_cell(project, terminal_kind='planned', plan_steps=3)
        assert gone.result_path is not None
        gone.result_path.unlink()

        report = await _architect_report(project)

        assert report.complete is False
        assert LineTag.RESULT_MISSING in _architect_line(report, CANDIDATE).tags
        assert gone.cell_id in await rendered(project, shape=ShadowShape.ARCHITECT)


_DF = ('df', 'feature', 'full')
_REIFY = ('reify', 'bugfix', 'scoped')


async def _seed_two_strata(project: SeededProject) -> None:
    """df: three usable pairs at $1; reify: one usable and one not at $2, plus one unpaired."""
    df = [seed_scored_cell(project, stratum=_DF, cost_usd=1.0) for _ in range(3)]
    reify = [
        seed_scored_cell(project, stratum=_REIFY, cost_usd=2.0),
        seed_scored_cell(project, stratum=_REIFY, cost_usd=2.0, metrics={'tests_pass': False}),
    ]
    seed_scored_cell(project, stratum=_REIFY, reference_kind=ReferenceKind.NONE)
    for cell in (*df, *reify):
        await seed_production_cost(project.db_path, PROJECT_ID, cell.task_id, 4.0, _AFTER_OPEN)


class TestStrata:
    @pytest.mark.asyncio
    async def test_a_line_carries_one_sorted_entry_per_stratum(self, project):
        await _seed_two_strata(project)

        line = _line(await _report(project, n_min=3), CANDIDATE)

        assert [stratum.stratum for stratum in line.strata] == [_DF, _REIFY]
        df, reify = line.strata
        assert (df.pairs, df.unpaired, df.primary.mean) == (3, 0, 0.0)
        assert (reify.pairs, reify.unpaired, reify.primary.mean) == (2, 1, -0.5)
        assert reify.primary.variance == statistics.variance([0.0, -1.0])
        assert reify.primary.ci_low is not None
        assert (df.candidate_cost.usd_per_outcome, reify.candidate_cost.usd_per_outcome) == (1.0, 4.0)
        assert df.incumbent_cost is not None and reify.incumbent_cost is not None
        assert (df.incumbent_cost.usd_per_outcome, reify.incumbent_cost.usd_per_outcome) == (4.0, 4.0)
        assert LineTag.UNDERPOWERED not in df.tags
        assert LineTag.UNDERPOWERED in reify.tags

    @pytest.mark.asyncio
    async def test_a_stratum_reads_as_a_report_over_its_cells_alone(self, project, tmp_path):
        await _seed_two_strata(project)
        (tmp_path / 'alone').mkdir()
        alone = make_project(tmp_path / 'alone')
        for _ in range(3):
            seed_scored_cell(alone, stratum=_DF)

        [df, _] = _line(await _report(project), CANDIDATE).strata
        whole = _line(await _report(alone), CANDIDATE)

        assert (df.pairs, df.unpaired) == (whole.pairs, whole.unpaired)
        assert df.primary == whole.primary

    @pytest.mark.asyncio
    async def test_an_architect_line_carries_strata_without_an_incumbent_cost(self, project):
        seed_architect_cell(project, terminal_kind='planned', plan_steps=3, stratum=_DF)
        seed_architect_cell(project, terminal_kind='declined', stratum=_REIFY)

        line = _architect_line(await _architect_report(project), CANDIDATE)

        assert [(s.stratum, s.pairs, s.primary.mean) for s in line.strata] == [
            (_DF, 1, 0.0), (_REIFY, 1, -1.0),
        ]
        assert all(stratum.incumbent_cost is None for stratum in line.strata)

    @pytest.mark.asyncio
    async def test_the_json_lists_each_lines_strata(self, project):
        await _seed_two_strata(project)

        payload = json.loads(json.dumps((await _report(project, n_min=3)).to_dict()))

        [line] = payload['lines']
        assert [entry['stratum'] for entry in line['strata']] == [list(_DF), list(_REIFY)]
        for entry in line['strata']:
            assert set(entry) == {
                'stratum', 'pairs', 'unpaired', 'primary_outcome', 'candidate_cost',
                'incumbent_cost', 'tags',
            }
            assert set(entry['candidate_cost']) == _COST_KEYS
        assert line['strata'][1]['tags'] == ['UNDERPOWERED']
        assert line['strata'][1]['primary_outcome']['mean_difference'] == -0.5

    @pytest.mark.asyncio
    async def test_the_text_renders_a_titled_per_stratum_section(self, project):
        await _seed_two_strata(project)

        text = await rendered(project, n_min=3)
        header, rows = titled_rows(text, STRATA_TITLE)

        assert header == STRATA_COLUMNS
        assert [(row['candidate'], row['stratum'], row['pairs']) for row in rows] == [
            (CANDIDATE, 'df/feature/full', '3'), (CANDIDATE, 'reify/bugfix/scoped', '2'),
        ]
        assert rows[1]['$/outcome cand'] == '4.00'
        assert rows[1]['$/outcome inc'] == '4.00'
        assert rows[1]['tags'] == 'UNDERPOWERED'
