"""The multi-shape shadow report (evals/shadow_full_report.py): the one composer of every section.

Driven through ``read_full_report`` and ``render_full_text`` against a real
runs.db and real result JSONs, all seeded through ``_shadow_report_seed``.
"""

from __future__ import annotations

import json
from collections import Counter
from datetime import UTC, datetime
from pathlib import Path

import _shadow_all_in_seed as all_in_seed
import pytest
from _shadow_judge_seed import seat, write_judgement
from _shadow_report_seed import (
    ALL_SETTLED_TITLE,
    ARCHITECT_TITLE,
    CANDIDATE,
    CONTRACTED_COLUMNS,
    PAIRED_TITLE,
    PROJECT_ID,
    STRATA_TITLE,
    SeededProject,
    make_project,
    section_rows,
    seed_consequence_chain,
    seed_scored_cell,
    seed_tipped_cell,
    table_header,
    table_row,
    table_rows,
)

from orchestrator.evals.shadow_all_in import ALL_IN_TITLE, AllInPricing
from orchestrator.evals.shadow_arms import (
    ARM_PAIRS_TITLE,
    COMPLETENESS_TITLE,
    HEADLINE_TITLE,
    block_completeness,
    read_arm_skips,
)
from orchestrator.evals.shadow_cell_readings import (
    CellWindow,
    UnsupportedShapeError,
    read_shape_cells,
    shape_rule,
)
from orchestrator.evals.shadow_full_report import (
    FullShadowReport,
    read_full_report,
    render_full_text,
)
from orchestrator.evals.shadow_judge_records import JudgeName, Side, judgements_path
from orchestrator.evals.shadow_judge_report import JUDGING_TITLE
from orchestrator.evals.shadow_report import RunsDbMissingError
from orchestrator.event_store import EventStore, EventType, ShadowSkipReason
from orchestrator.run_store import RunStore, ShadowCellQuery
from orchestrator.shadow_types import ShadowShape, ShadowSubject

CTL = 'implementer-opus-xhigh-control'
OTHER = 'kimi-k2-endpoint'
ARCHITECT = 'architect-fable52-max'
E2E = 'end-to-end-fable52'
PHASE_SHAPES = tuple(shape for shape in ShadowShape if shape.subject is ShadowSubject.PHASE)
_N_MIN = 2
_PRICING = AllInPricing(
    sheet=all_in_seed.SHEET, rules=all_in_seed.RULES, path=Path('/sheets/eval-price-sheet.yaml'),
)


@pytest.fixture
def project(tmp_path: Path) -> SeededProject:
    return make_project(tmp_path)


def _seed_every_shape(project: SeededProject) -> None:
    """Implementer blocks for the control and two candidates, a consequence chain pair, an end-to-end cell."""
    for task in ('t1', 't2', 't3'):
        seed_scored_cell(project, candidate=CTL, task_id=task, cost_usd=1.0)
        seed_scored_cell(project, candidate=CANDIDATE, task_id=task, cost_usd=2.0)
    seed_scored_cell(project, candidate=OTHER, task_id='t1', cost_usd=3.0)
    seed_consequence_chain(project, terminal_kind='planned', candidate=ARCHITECT, task_id='t4')
    seed_consequence_chain(
        project, terminal_kind='declined', with_leg_two=False, candidate=ARCHITECT, task_id='t5',
    )
    seed_scored_cell(project, shape=ShadowShape.END_TO_END, candidate=E2E, task_id='t6')


def _skip(project: SeededProject, candidate: str, task: str, reason: ShadowSkipReason) -> None:
    """One implementer skip as ShadowCoordinator._emit_skip writes it."""
    written = EventStore(project.db_path, 'run-shadow').emit(
        EventType.shadow_cell_skipped,
        task_id=task,
        data={'reason': reason.value, 'shape': ShadowShape.IMPLEMENTER.value, 'candidate': candidate},
    )
    assert written is not None


async def _full(
    project: SeededProject,
    *,
    shapes: tuple[ShadowShape, ...] = PHASE_SHAPES,
    candidate: str | None = None,
    control: str | None = CTL,
    window: CellWindow | None = None,
) -> FullShadowReport:
    return await read_full_report(
        project.db_path, project_id=PROJECT_ID, shapes=shapes, candidate=candidate,
        control=control, n_min=_N_MIN, window=window,
        pricing=_PRICING if ShadowShape.IMPLEMENTER in shapes else None,
    )


def _section(report: FullShadowReport, shape: ShadowShape):
    [found] = [section for section in report.sections if section.report.shape is shape]
    return found


class TestComposition:
    @pytest.mark.asyncio
    async def test_each_requested_shape_has_one_section_in_shape_order(self, project):
        _seed_every_shape(project)

        report = await _full(project, shapes=tuple(reversed(PHASE_SHAPES)))

        assert [section.report.shape for section in report.sections] == list(PHASE_SHAPES)

    @pytest.mark.asyncio
    async def test_a_section_holds_its_shapes_lines_arms_and_completeness(self, project):
        _seed_every_shape(project)

        report = await _full(project)

        implementer = _section(report, ShadowShape.IMPLEMENTER)
        assert {line.key.candidate for line in implementer.report.lines} == {CTL, CANDIDATE, OTHER}
        assert {(c.arm.candidate, c.against.candidate) for c in implementer.arms if c.headline} == {
            (CANDIDATE, CTL), (OTHER, CTL),
        }
        assert implementer.completeness.shape is ShadowShape.IMPLEMENTER
        assert implementer.completeness.blocks == 3
        architect = _section(report, ShadowShape.ARCHITECT)
        assert architect.report.lines == ()
        assert [line.key.candidate for line in architect.report.architect_lines] == [ARCHITECT]
        consequence = _section(report, ShadowShape.ARCHITECT_CONSEQUENCE)
        assert [line.key.candidate for line in consequence.report.lines] == [ARCHITECT]
        assert [line.key.candidate for line in _section(report, ShadowShape.END_TO_END).report.lines] == [E2E]

    @pytest.mark.asyncio
    async def test_the_completeness_counts_arm_skips_read_from_the_store(self, project):
        _seed_every_shape(project)
        _skip(project, CANDIDATE, 't7', ShadowSkipReason.NO_CREDENTIALS)

        report = await _full(project, shapes=(ShadowShape.IMPLEMENTER,))

        cells = read_shape_cells(project.store, PROJECT_ID, ShadowShape.IMPLEMENTER, None)
        skips = read_arm_skips(project.db_path, ShadowShape.IMPLEMENTER, None)
        assert _section(report, ShadowShape.IMPLEMENTER).completeness == block_completeness(cells, skips)

    @pytest.mark.asyncio
    async def test_each_shapes_cells_are_read_once_over_every_arm(self, project, monkeypatch):
        # Counted at the store's public query, so the property holds however the
        # composer reaches its reader: one query per shape, plus one for its
        # parent shape's cells, each over every arm (the candidate filter is
        # applied in memory).
        _seed_every_shape(project)
        queries: list[ShadowCellQuery] = []
        real = RunStore.find_shadow_cells

        def counting(store, query):
            queries.append(query)
            return real(store, query)

        monkeypatch.setattr(RunStore, 'find_shadow_cells', counting)

        await _full(project, candidate=CANDIDATE)

        parents = [shape_rule(shape).parent_shape for shape in PHASE_SHAPES]
        expected = Counter([*PHASE_SHAPES, *(parent for parent in parents if parent is not None)])
        assert Counter(query.shape for query in queries) == expected
        assert {query.candidate for query in queries} == {None}

    @pytest.mark.asyncio
    async def test_a_missing_runs_db_is_refused_before_any_store_is_opened(self, tmp_path):
        missing = tmp_path / 'nowhere' / 'runs.db'

        with pytest.raises(RunsDbMissingError):
            await read_full_report(
                missing, project_id=PROJECT_ID, shapes=PHASE_SHAPES, candidate=None,
                control=None, n_min=_N_MIN, pricing=_PRICING,
            )
        assert not missing.parent.exists()

    @pytest.mark.asyncio
    async def test_the_steward_shape_is_refused_as_no_phase_shape(self, project):
        with pytest.raises(UnsupportedShapeError):
            await _full(project, shapes=(ShadowShape.STEWARD,))

    @pytest.mark.asyncio
    async def test_pricing_is_required_exactly_with_the_implementer_shape(self, project):
        with pytest.raises(ValueError, match='pricing is required'):
            await read_full_report(
                project.db_path, project_id=PROJECT_ID, shapes=(ShadowShape.IMPLEMENTER,), candidate=None,
                control=CTL, n_min=_N_MIN, pricing=None,
            )
        with pytest.raises(ValueError, match='pricing is required'):
            await read_full_report(
                project.db_path, project_id=PROJECT_ID, shapes=(ShadowShape.ARCHITECT,), candidate=None,
                control=CTL, n_min=_N_MIN, pricing=_PRICING,
            )

    @pytest.mark.asyncio
    async def test_a_report_without_the_implementer_shape_has_no_all_in_section(self, project):
        report = await _full(project, shapes=(ShadowShape.ARCHITECT,))

        assert report.all_in is None


def _title_positions(text: str, titles: list[str]) -> list[int]:
    lines = text.splitlines()
    return [lines.index(title) for title in titles]


def _judge_one_pair(project: SeededProject) -> None:
    control = seed_tipped_cell(project, candidate=CTL, task_id='t9')
    candidate = seed_tipped_cell(project, candidate=CANDIDATE, task_id='t9')
    write_judgement(
        candidate, control,
        seat(candidate, JudgeName.OPUS, Side.CANDIDATE), seat(candidate, JudgeName.SOL, Side.TIE),
    )


class TestText:
    @pytest.mark.asyncio
    async def test_the_sections_follow_in_the_one_order_each_under_its_title(self, project):
        _seed_every_shape(project)
        _seed_two_strata_for(project)
        _judge_one_pair(project)
        _skip(project, CANDIDATE, 't7', ShadowSkipReason.NO_CREDENTIALS)

        text = render_full_text(await _full(project))

        positions = _title_positions(text, [
            HEADLINE_TITLE, ARM_PAIRS_TITLE, COMPLETENESS_TITLE, PAIRED_TITLE, ARCHITECT_TITLE,
            STRATA_TITLE, ALL_SETTLED_TITLE, JUDGING_TITLE,
        ])
        assert positions == sorted(positions)
        assert positions[0] > 0

    @pytest.mark.asyncio
    async def test_the_preamble_names_project_store_n_min_control_and_window(self, project):
        _seed_every_shape(project)
        window = CellWindow(running_from=datetime(2026, 10, 1, tzinfo=UTC), served_model='glm-5.3')

        text = render_full_text(await _full(project, window=window))
        preamble = text.split('\n\n')[0]

        for fact in (
            PROJECT_ID, str(project.db_path), f'n_min {_N_MIN}', 'not a power calculation',
            f'control: {CTL}', '2026-10-01', 'glm-5.3',
            *(shape.value for shape in PHASE_SHAPES),
        ):
            assert fact in preamble

    @pytest.mark.asyncio
    async def test_without_a_control_the_preamble_says_so(self, project):
        _seed_every_shape(project)

        text = render_full_text(await _full(project, control=None))

        assert 'no control arm (shadow_eval.control)' in text.split('\n\n')[0]
        assert 'window: every cell' in text.split('\n\n')[0]

    @pytest.mark.asyncio
    async def test_the_paired_table_keeps_the_contracted_header_and_tags_the_control_line(
        self, project,
    ):
        _seed_every_shape(project)

        text = render_full_text(await _full(project))

        assert table_header(text) == CONTRACTED_COLUMNS
        assert 'CONTROL' in table_row(text, CTL)['tags']
        assert {row['shape'] for row in table_rows(text)} == {
            ShadowShape.IMPLEMENTER.value, ShadowShape.ARCHITECT_CONSEQUENCE.value,
            ShadowShape.END_TO_END.value,
        }

    @pytest.mark.asyncio
    async def test_the_headline_sets_each_arm_against_the_control(self, project):
        _seed_every_shape(project)

        text = render_full_text(await _full(project))

        rows = section_rows(text, HEADLINE_TITLE)
        assert {(row['shape'], row['arm'], row['against']) for row in rows} == {
            (ShadowShape.IMPLEMENTER.value, CANDIDATE, CTL), (ShadowShape.IMPLEMENTER.value, OTHER, CTL),
        }

    @pytest.mark.asyncio
    async def test_the_strata_section_names_each_rows_shape(self, project):
        _seed_every_shape(project)

        text = render_full_text(await _full(project))

        rows = section_rows(text, STRATA_TITLE)
        assert {(row['shape'], row['candidate']) for row in rows} >= {
            (ShadowShape.ARCHITECT.value, ARCHITECT),
            (ShadowShape.ARCHITECT_CONSEQUENCE.value, ARCHITECT),
        }

    @pytest.mark.asyncio
    @pytest.mark.defect('review:5392:72e3758958a6')
    async def test_the_all_settled_rows_name_each_rows_shape(self, project):
        # A real slate reuses a name across shapes: config.py::ShadowEvalConfig.end_to_end_candidates
        # requires every end-to-end candidate to be in candidates, so one name has two lines.
        seed_scored_cell(project, candidate=OTHER, task_id='a1')
        seed_scored_cell(project, candidate=OTHER, task_id='a2')
        seed_scored_cell(project, candidate=OTHER, task_id='a3', shape=ShadowShape.END_TO_END)

        text = render_full_text(
            await _full(project, shapes=(ShadowShape.IMPLEMENTER, ShadowShape.END_TO_END)),
        )

        rows = section_rows(text, ALL_SETTLED_TITLE)
        assert sorted((row['shape'], row['candidate'], row['settled']) for row in rows) == [
            (ShadowShape.END_TO_END.value, OTHER, '1'), (ShadowShape.IMPLEMENTER.value, OTHER, '2'),
        ]
        assert len({tuple(row.values()) for row in rows}) == len(rows)

    @pytest.mark.asyncio
    async def test_no_judgement_stored_means_no_judging_section(self, project):
        _seed_every_shape(project)

        text = render_full_text(await _full(project))

        assert JUDGING_TITLE not in text

    @pytest.mark.asyncio
    async def test_an_empty_store_says_no_cells_match(self, project):
        text = render_full_text(await _full(project))

        assert 'no shadow cells match' in text
        assert 'INCOMPLETE' not in text

    @pytest.mark.asyncio
    async def test_the_trailer_closes_the_text(self, project):
        _seed_every_shape(project)
        _judge_one_pair(project)
        chain = seed_consequence_chain(
            project, terminal_kind='planned', candidate=ARCHITECT, task_id='t8',
        )
        assert chain.leg_two is not None and chain.leg_two.result_path is not None
        chain.leg_two.result_path.unlink()

        text = render_full_text(await _full(project))

        assert text.rstrip().splitlines()[-1].startswith('INCOMPLETE')
        assert text.index(JUDGING_TITLE) < text.index('result_missing:')


def _seed_two_strata_for(project: SeededProject) -> None:
    seed_scored_cell(
        project, candidate=CANDIDATE, task_id='s1', stratum=('reify', 'bugfix', 'scoped'),
    )


class TestCandidateFilter:
    @pytest.mark.asyncio
    async def test_the_candidate_keeps_its_lines_comparisons_and_completeness_rows(self, project):
        _seed_every_shape(project)

        report = await _full(project, candidate=CANDIDATE)

        implementer = _section(report, ShadowShape.IMPLEMENTER)
        assert [line.key.candidate for line in implementer.report.lines] == [CANDIDATE]
        assert implementer.arms
        assert all(CANDIDATE in (c.arm.candidate, c.against.candidate) for c in implementer.arms)
        assert [arm.candidate for arm in implementer.completeness.arms] == [CANDIDATE]
        assert implementer.completeness.blocks == 3
        assert _section(report, ShadowShape.END_TO_END).report.lines == ()

    @pytest.mark.asyncio
    async def test_the_candidate_keeps_only_its_own_judgements(self, project):
        _judge_one_pair(project)

        report = await _full(project, candidate=OTHER)

        assert _section(report, ShadowShape.IMPLEMENTER).report.judging is None


class TestComplete:
    @pytest.mark.asyncio
    async def test_a_missing_result_in_any_shape_makes_the_report_incomplete(self, project):
        _seed_every_shape(project)
        assert (await _full(project)).complete is True
        chain = seed_consequence_chain(
            project, terminal_kind='planned', candidate=ARCHITECT, task_id='t8',
        )
        assert chain.leg_two is not None and chain.leg_two.result_path is not None
        chain.leg_two.result_path.unlink()

        report = await _full(project)

        assert report.complete is False
        assert report.to_dict()['complete'] is False

    @pytest.mark.asyncio
    async def test_an_unreadable_judgement_leaves_the_report_complete(self, project):
        _seed_every_shape(project)
        _judge_one_pair(project)
        judgements_path(_candidate_result(project, 't9')).write_text('{not json')

        report = await _full(project)

        judging = _section(report, ShadowShape.IMPLEMENTER).report.judging
        assert judging is not None and judging.complete is False
        assert report.complete is True


def _candidate_result(project: SeededProject, task: str) -> Path:
    [cell] = [
        cell for cell in project.store.find_shadow_cells(
            ShadowCellQuery(PROJECT_ID, shape=ShadowShape.IMPLEMENTER, candidate=CANDIDATE),
        )
        if cell.task_id == task
    ]
    assert cell.result_path is not None
    return cell.result_path


class TestJson:
    @pytest.mark.asyncio
    async def test_the_dict_names_its_kind_store_and_every_shape(self, project):
        _seed_every_shape(project)
        window = CellWindow(running_before=datetime(2027, 1, 1, tzinfo=UTC))

        payload = json.loads(json.dumps((await _full(project, window=window)).to_dict()))

        assert set(payload) == {
            'kind', 'project_id', 'db_path', 'n_min', 'control', 'window', 'complete', 'shapes', 'all_in',
        }
        assert payload['kind'] == 'shadow_report'
        assert (payload['project_id'], payload['db_path']) == (PROJECT_ID, str(project.db_path))
        assert (payload['n_min'], payload['control'], payload['complete']) == (_N_MIN, CTL, True)
        assert payload['window'] == window.to_dict()
        assert [entry['shape'] for entry in payload['shapes']] == [s.value for s in PHASE_SHAPES]
        for entry in payload['shapes']:
            assert set(entry) == {
                'shape', 'lines', 'architect_lines', 'judging', 'arms', 'completeness',
            }

    @pytest.mark.asyncio
    async def test_each_shape_entry_carries_its_sections_machine_forms(self, project):
        _seed_every_shape(project)

        report = await _full(project)
        payload = json.loads(json.dumps(report.to_dict()))

        implementer = _section(report, ShadowShape.IMPLEMENTER)
        [entry] = [e for e in payload['shapes'] if e['shape'] == ShadowShape.IMPLEMENTER.value]
        assert entry['lines'] == json.loads(json.dumps([line.to_dict() for line in implementer.report.lines]))
        assert entry['arms'] == json.loads(json.dumps([c.to_dict() for c in implementer.arms]))
        assert entry['completeness'] == json.loads(json.dumps(implementer.completeness.to_dict()))
        assert entry['judging'] is None
        [architect] = [e for e in payload['shapes'] if e['shape'] == ShadowShape.ARCHITECT.value]
        assert [line['candidate'] for line in architect['architect_lines']] == [ARCHITECT]



class TestAllIn:
    """The all-in section (evals/shadow_all_in.py), composed right after the headline."""

    @pytest.mark.asyncio
    async def test_the_all_in_block_sits_between_the_headline_and_arm_against_arm(self, project):
        all_in_seed.seed_all_in_store(project)

        text = render_full_text(await _full(project, shapes=(ShadowShape.IMPLEMENTER,)))

        positions = _title_positions(text, [HEADLINE_TITLE, ALL_IN_TITLE, ARM_PAIRS_TITLE])
        assert positions == sorted(positions)

    @pytest.mark.asyncio
    async def test_the_dict_carries_the_all_in_reports_dict(self, project):
        all_in_seed.seed_all_in_store(project)

        report = await _full(project, shapes=(ShadowShape.IMPLEMENTER,))

        assert report.all_in is not None
        assert json.loads(json.dumps(report.to_dict()))['all_in'] == json.loads(
            json.dumps(report.all_in.to_dict()),
        )

    @pytest.mark.asyncio
    async def test_a_report_without_the_implementer_shape_has_no_all_in(self, project):
        all_in_seed.seed_all_in_store(project)

        report = await _full(project, shapes=(ShadowShape.ARCHITECT,))

        assert report.all_in is None
        assert ALL_IN_TITLE not in render_full_text(report)
