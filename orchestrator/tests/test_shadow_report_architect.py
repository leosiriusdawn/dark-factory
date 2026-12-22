"""The architect shape's line (leg 1) in the C5 report (evals/shadow_report.py::ArchitectLine).

Split from test_shadow_report.py, whose subject is the workflow lines, to keep
that file under heuristic 14's soft ceiling. Driven, like it, through
``read_shadow_report`` against a real runs.db and real result JSONs, with the
text read back from the full report through the architect section's title.
"""

from __future__ import annotations

import json
from pathlib import Path

import pytest
from _shadow_report_seed import (
    ARCHITECT_COLUMNS,
    ARCHITECT_TITLE,
    CANDIDATE,
    COST_PER_OUTCOME_KEYS,
    LOST_TO_RESTARTS,
    OTHER_CANDIDATE,
    PROJECT_ID,
    SeededProject,
    architect_header,
    architect_rows,
    make_project,
    rendered,
    seed_architect_cell,
    seed_cell,
)

from orchestrator.evals.shadow_report import (
    ArchitectLine,
    LineTag,
    ShadowReport,
    read_shadow_report,
)
from orchestrator.shadow_run_contract import CellEndReason
from orchestrator.shadow_types import CostBasis, ReferenceKind, ShadowCellState, ShadowShape


@pytest.fixture
def project(tmp_path: Path) -> SeededProject:
    return make_project(tmp_path)


async def _architect_report(
    project: SeededProject, *, n_min: int = 12, control: str | None = None,
) -> ShadowReport:
    return await read_shadow_report(
        project.db_path, project_id=PROJECT_ID, shape=ShadowShape.ARCHITECT,
        candidate=None, n_min=n_min, control=control,
    )


def _architect_line(
    report: ShadowReport, candidate: str, cost_basis: CostBasis = CostBasis.METERED,
) -> ArchitectLine:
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
        assert set(line['candidate_cost']) == COST_PER_OUTCOME_KEYS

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

    @pytest.mark.asyncio
    async def test_an_architect_line_carries_strata_without_an_incumbent_cost(self, project):
        df, reify = ('df', 'feature', 'full'), ('reify', 'bugfix', 'scoped')
        seed_architect_cell(project, terminal_kind='planned', plan_steps=3, stratum=df)
        seed_architect_cell(project, terminal_kind='declined', stratum=reify)

        line = _architect_line(await _architect_report(project), CANDIDATE)

        assert [(s.stratum, s.pairs, s.primary.mean) for s in line.strata] == [
            (df, 1, 0.0), (reify, 1, -1.0),
        ]
        assert all(stratum.incumbent_cost is None for stratum in line.strata)
