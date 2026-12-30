"""The per-cell layer of the shadow report (evals/shadow_cell_readings.py): CellWindow and read_shape_cells.

The window is PRD θ2's decision-12 split: a candidate's cells split by
served_model and at a change date on running_at. One mechanism filters every
row read, so a consequence line's leg-1 cells and the stored side-by-side
judgements are windowed with the cells themselves.
"""

from __future__ import annotations

import json
from datetime import datetime, timedelta
from typing import Any

import pytest
from _shadow_judge_seed import seat, seed_judged_task, write_judgement
from _shadow_report_seed import (
    CANDIDATE,
    OPENED_AT,
    PROJECT_ID,
    SeededProject,
    make_project,
    seed_cell,
    seed_consequence_chain,
    seed_scored_cell,
)

from orchestrator.evals.shadow_cell_readings import CellWindow, read_shape_cells
from orchestrator.evals.shadow_judge_records import JudgeName, Side
from orchestrator.evals.shadow_report import ShadowReport, read_shadow_report
from orchestrator.shadow_types import ShadowCellState, ShadowShape

_CHANGE = OPENED_AT + timedelta(minutes=30)


@pytest.fixture
def project(tmp_path) -> SeededProject:
    return make_project(tmp_path)


def _ran(at: datetime, model: str | None = None) -> dict[str, Any]:
    """The run fields of a cell that started at *at* and ended, served by *model*."""
    return {'running_at': at, 'run_ended_at': at + timedelta(minutes=10), 'served_model': model}


def _before() -> dict[str, Any]:
    return _ran(_CHANGE - timedelta(minutes=5))


def _after() -> dict[str, Any]:
    return _ran(_CHANGE + timedelta(minutes=5))


def _ids(project: SeededProject, window: CellWindow | None, shape=ShadowShape.IMPLEMENTER) -> set[str]:
    return {
        cell.cell_id
        for cell in read_shape_cells(project.store, PROJECT_ID, shape, None, window=window).cells
    }


async def _report(
    project: SeededProject, window: CellWindow | None, shape=ShadowShape.IMPLEMENTER,
) -> ShadowReport:
    return await read_shadow_report(
        project.db_path, project_id=PROJECT_ID, shape=shape, candidate=None, n_min=1,
        window=window,
    )


class TestDateWindow:
    def test_running_from_keeps_cells_that_started_at_or_after_the_date(self, project):
        early = seed_scored_cell(project, **_before())
        on_the_date = seed_scored_cell(project, **_ran(_CHANGE))
        late = seed_scored_cell(project, **_after())

        assert _ids(project, CellWindow(running_from=_CHANGE)) == {on_the_date.cell_id, late.cell_id}
        assert _ids(project, CellWindow(running_before=_CHANGE)) == {early.cell_id}

    @pytest.mark.asyncio
    async def test_the_two_windows_partition_the_pairs(self, project):
        for _ in range(2):
            seed_scored_cell(project, **_before())
        for _ in range(3):
            seed_scored_cell(project, **_after())

        [whole] = (await _report(project, None)).lines
        [before] = (await _report(project, CellWindow(running_before=_CHANGE))).lines
        [after] = (await _report(project, CellWindow(running_from=_CHANGE))).lines

        assert (before.pairs, after.pairs) == (2, 3)
        assert before.pairs + after.pairs == whole.pairs

    @pytest.mark.parametrize('window', [
        CellWindow(running_from=_CHANGE), CellWindow(running_before=_CHANGE),
    ])
    def test_a_cell_that_never_ran_is_out_of_any_dated_window(self, project, window):
        seed_cell(project.store, state=ShadowCellState.EXPIRED)

        assert _ids(project, window) == set()

    def test_a_cell_that_never_ran_is_kept_without_a_window(self, project):
        never = seed_cell(project.store, state=ShadowCellState.EXPIRED)

        assert _ids(project, None) == {never.cell_id}


class TestServedModel:
    def test_only_cells_served_by_the_model_are_kept(self, project):
        served = seed_scored_cell(project, **_ran(_CHANGE, 'glm-5.3'))
        seed_scored_cell(project, **_ran(_CHANGE, 'glm-5.2'))
        seed_scored_cell(project)

        assert _ids(project, CellWindow(served_model='glm-5.3')) == {served.cell_id}


class TestConsequenceLines:
    @pytest.mark.asyncio
    async def test_the_window_applies_to_the_leg_one_cells_too(self, project):
        seed_consequence_chain(project, terminal_kind='declined', with_leg_two=False, **_before())
        seed_consequence_chain(project, terminal_kind='planned', **_after())

        [whole] = (await _report(project, None, ShadowShape.ARCHITECT_CONSEQUENCE)).lines
        [after] = (await _report(
            project, CellWindow(running_from=_CHANGE), ShadowShape.ARCHITECT_CONSEQUENCE,
        )).lines

        assert whole.terminal_kinds == (('declined', 1), ('planned', 1))
        assert after.terminal_kinds == (('planned', 1),)

    def test_a_served_model_window_reads_a_chain_by_its_leg_one_model(self, project):
        # Leg 1 is served by the candidate architect's model and leg 2 by the
        # incumbent implementer's, so the window keeps a chain by leg 1 alone:
        # filtering leg 2 by the architect's model would leave no pairs.
        kept = seed_consequence_chain(
            project, terminal_kind='planned', **_ran(_CHANGE, 'fable-5.2'),
            leg_two_overrides={'served_model': 'opus-4.8'},
        )
        seed_consequence_chain(
            project, terminal_kind='planned', **_ran(_CHANGE, 'opus-4.8'),
            leg_two_overrides={'served_model': 'opus-4.8'},
        )

        cells = read_shape_cells(
            project.store, PROJECT_ID, ShadowShape.ARCHITECT_CONSEQUENCE, None,
            window=CellWindow(served_model='fable-5.2'),
        )

        assert kept.leg_two is not None
        assert [cell.cell_id for cell in cells.cells] == [kept.leg_two.cell_id]
        assert [cell.cell_id for cell in cells.parents] == [kept.leg_one.cell_id]

    def test_a_served_model_window_naming_the_implementer_reads_no_chain(self, project):
        seed_consequence_chain(
            project, terminal_kind='planned', **_ran(_CHANGE, 'fable-5.2'),
            leg_two_overrides={'served_model': 'opus-4.8'},
        )

        cells = read_shape_cells(
            project.store, PROJECT_ID, ShadowShape.ARCHITECT_CONSEQUENCE, None,
            window=CellWindow(served_model='opus-4.8'),
        )

        assert (cells.cells, cells.parents) == ((), ())


class TestJudgements:
    def test_only_the_windowed_cells_judgements_are_read(self, project):
        records = []
        for task_id, ran in (('7101', _before()), ('7102', _after())):
            control, arms = seed_judged_task(project, task_id, candidates=(CANDIDATE,), **ran)
            records.append(write_judgement(
                arms[CANDIDATE], control, seat(arms[CANDIDATE], JudgeName.OPUS, Side.CANDIDATE),
            ))

        cells = read_shape_cells(
            project.store, PROJECT_ID, ShadowShape.IMPLEMENTER, None,
            window=CellWindow(running_from=_CHANGE),
        )

        assert cells.judgements.records == (records[1],)


class TestValidation:
    def test_a_naive_start_bound_is_refused_naming_it(self):
        with pytest.raises(ValueError, match='running_from'):
            CellWindow(running_from=datetime(2026, 10, 1, 12, 0))

    def test_a_naive_end_bound_is_refused_naming_it(self):
        with pytest.raises(ValueError, match='running_before'):
            CellWindow(running_before=datetime(2026, 10, 1, 12, 0))

    def test_an_empty_date_range_is_refused_naming_both_bounds(self):
        with pytest.raises(ValueError) as excinfo:
            CellWindow(running_from=_CHANGE, running_before=_CHANGE)

        assert str(excinfo.value).count(_CHANGE.isoformat()) == 2


class TestSerialisedForm:
    def test_to_dict_names_each_bound_or_null(self):
        window = CellWindow(running_from=_CHANGE, served_model='glm-5.3')

        assert window.to_dict() == {
            'running_from': _CHANGE.isoformat(), 'running_before': None, 'served_model': 'glm-5.3',
        }

    @pytest.mark.asyncio
    async def test_the_report_records_its_window(self, project):
        seed_scored_cell(project, **_after())
        window = CellWindow(running_from=_CHANGE)

        payload = json.loads(json.dumps((await _report(project, window)).to_dict()))

        assert payload['window'] == window.to_dict()
        assert (await _report(project, None)).to_dict()['window'] is None
