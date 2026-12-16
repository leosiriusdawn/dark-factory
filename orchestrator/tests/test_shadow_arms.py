"""One shape's arms compared with each other over the tasks they share (evals/shadow_arms.py).

Contract: plans/live-shadow-eval-prd.md C5 and the 2026-11-25 amendment. The
headline is each candidate against the control, with no production landing
needed: C4 scores gates and review with reference_kind none too.
"""

from __future__ import annotations

import json
import re
import sqlite3
import statistics
from datetime import UTC, datetime
from typing import Any

import pytest
from _shadow_report_seed import (
    BLOCKED_REVIEW_METRICS,
    PROJECT_ID,
    UNREVIEWED_METRICS,
    SeededProject,
    make_project,
    seed_architect_cell,
    seed_cell,
    seed_consequence_chain,
    seed_scored_cell,
)

from orchestrator.evals.shadow_arms import (
    ArmComparison,
    ArmKey,
    ArmTag,
    BlockCompleteness,
    BlockGap,
    block_completeness,
    compare_arms,
    read_arm_skips,
    render_arm_pairs,
    render_completeness,
    render_headline,
)
from orchestrator.evals.shadow_cell_readings import CellWindow, read_shape_cells
from orchestrator.event_store import EventStore, EventType, ShadowSkipReason
from orchestrator.shadow_run_contract import CellEndReason
from orchestrator.shadow_types import CostBasis, ReferenceKind, ShadowCellState, ShadowShape

CTL = 'ctl'
ALPHA = 'alpha'
BETA = 'beta'
_FAILING = {'tests_pass': False}
HEADLINE_TITLE = 'headline: each arm against the control (shadow_eval.control), over the tasks both scored'
ARM_PAIRS_TITLE = 'arm against arm: every other pair once, first name minus second, over the tasks both scored'
ARM_COLUMNS = (
    'shape', 'arm', 'against', 'shared', 'Δ [95% CI]', 'var', '$/outcome Δ [95% CI]',
    '$/outcome arm', '$/outcome against', 'credits/outcome arm', 'credits/outcome against',
    'active min Δ', 'waited min Δ', 'tags',
)
COMPLETENESS_TITLE = (
    "block completeness: a block is a task with a cell or an arm skip; each arm's missed blocks "
    'by why'
)
COMPLETENESS_COLUMNS = (
    'shape', 'candidate', 'blocks', 'complete', 'missing', 'cap_excluded', 'stuck', 'failed',
    'lost_to_restarts', 'expired', 'in_flight', 'unreviewed', 'result_missing', 'no_credentials',
    'credits_exhausted', 'no_cell',
)


@pytest.fixture
def project(tmp_path) -> SeededProject:
    return make_project(tmp_path)


def _arms(
    project: SeededProject,
    *,
    control: str | None = CTL,
    n_min: int = 1,
    candidate: str | None = None,
    shape: ShadowShape = ShadowShape.IMPLEMENTER,
) -> tuple[ArmComparison, ...]:
    cells = read_shape_cells(project.store, PROJECT_ID, shape, None)
    return compare_arms(cells, control=control, n_min=n_min, candidate=candidate)


def _pair(comparisons, arm: str, against: str) -> ArmComparison:
    [found] = [c for c in comparisons if (c.arm.candidate, c.against.candidate) == (arm, against)]
    return found


def _seed(project: SeededProject, candidate: str, task: str, **overrides: Any):
    return seed_scored_cell(project, candidate=candidate, task_id=task, **overrides)


def _section(lines: list[str], title: str) -> list[dict[str, str]]:
    start = lines.index(title)
    header = re.split(r'\s{2,}', lines[start + 1].strip())
    rows = []
    for line in lines[start + 3:]:
        if not line.strip():
            break
        rows.append(dict(zip(header, re.split(r'\s{2,}', line.strip()), strict=True)))
    return rows


class TestSharedTasks:
    def test_a_task_both_arms_scored_is_shared_whatever_its_reference(self, project):
        _seed(project, CTL, 't1')
        _seed(project, ALPHA, 't1')
        _seed(project, CTL, 't2', reference_kind=ReferenceKind.NONE)
        _seed(project, ALPHA, 't2', reference_kind=ReferenceKind.NONE)
        _seed(project, ALPHA, 't3')

        assert _pair(_arms(project), ALPHA, CTL).shared == 2

    @pytest.mark.parametrize('excluded', [
        {'metrics': UNREVIEWED_METRICS},
        {'state': ShadowCellState.FAILED},
        {'state': ShadowCellState.CAP_EXCLUDED},
        {'state': ShadowCellState.EXPIRED},
        {'state': ShadowCellState.RUNNING},
        {'missing': True},
    ])
    def test_a_task_either_arm_did_not_score_is_not_shared(self, project, excluded):
        _seed(project, CTL, 't1')
        _seed(project, ALPHA, 't1')
        _seed(project, CTL, 't2')
        if 'state' in excluded:
            seed_cell(project.store, candidate=ALPHA, task_id='t2', state=excluded['state'])
        elif 'missing' in excluded:
            gone = _seed(project, ALPHA, 't2')
            assert gone.result_path is not None
            gone.result_path.unlink()
        else:
            _seed(project, ALPHA, 't2', metrics=excluded['metrics'])

        assert _pair(_arms(project), ALPHA, CTL).shared == 1


class TestOutcomeDifference:
    def test_the_difference_is_arm_minus_against_over_shared_tasks(self, project):
        for task, arm_ok, ctl_ok in (('t1', True, True), ('t2', False, True), ('t3', True, False),
                                     ('t4', True, True)):
            _seed(project, ALPHA, task, metrics=None if arm_ok else _FAILING)
            _seed(project, CTL, task, metrics=None if ctl_ok else _FAILING)

        outcome = _pair(_arms(project), ALPHA, CTL).outcome

        differences = [0.0, -1.0, 1.0, 0.0]
        assert (outcome.n, outcome.mean) == (4, 0.0)
        assert outcome.variance == statistics.variance(differences)
        assert outcome.ci_low is not None and outcome.ci_high is not None


class TestCostDifference:
    def test_cost_per_outcome_is_a_ratio_of_sums_per_arm(self, project):
        _seed(project, ALPHA, 't1', cost_usd=2.0)
        _seed(project, ALPHA, 't2', cost_usd=4.0, metrics=_FAILING)
        _seed(project, CTL, 't1', cost_usd=1.0)
        _seed(project, CTL, 't2', cost_usd=1.0)

        comparison = _pair(_arms(project), ALPHA, CTL)

        assert comparison.arm_cost.usd_per_outcome == 6.0
        assert comparison.against_cost.usd_per_outcome == 1.0
        assert comparison.cost.difference == 5.0
        assert comparison.cost.n == 2
        assert comparison.usd_imputed is False

    def test_an_imputed_arm_marks_the_dollar_difference_imputed(self, project):
        subscription = {'cost_basis': CostBasis.SUBSCRIPTION, 'cost_usd': 1.0, 'cost_credits': 3.0}
        _seed(project, ALPHA, 't1', **subscription)
        _seed(project, CTL, 't1', cost_usd=1.0)

        comparison = _pair(_arms(project), ALPHA, CTL)

        assert comparison.usd_imputed is True
        assert comparison.arm_cost.credits_per_outcome == 3.0
        assert comparison.against_cost.credits_per_outcome is None
        lines = render_headline(_arms(project))
        [row] = _section(lines, HEADLINE_TITLE)
        assert row['$/outcome arm'].endswith('[imputed]')
        assert row['$/outcome Δ [95% CI]'].endswith('[imputed]')
        assert not row['$/outcome against'].endswith('[imputed]')


class TestTimeDifferences:
    def test_time_differences_use_tasks_where_both_arms_recorded_the_field(self, project):
        _seed(project, ALPHA, 't1', metrics={'active_secs': 600.0, 'waited_secs': 60.0})
        _seed(project, CTL, 't1', metrics={'active_secs': 300.0})
        _seed(project, ALPHA, 't2', metrics={'active_secs': 900.0})
        _seed(project, CTL, 't2', metrics={'active_secs': 300.0, 'waited_secs': 30.0})
        _seed(project, ALPHA, 't3')
        _seed(project, CTL, 't3', metrics={'active_secs': 100.0})

        comparison = _pair(_arms(project), ALPHA, CTL)

        assert (comparison.active.n, comparison.active.mean) == (2, 450.0)
        assert (comparison.waited.n, comparison.waited.mean) == (0, None)


class TestControlHeadline:
    def _three_arms(self, project):
        for candidate in (BETA, CTL, ALPHA):
            _seed(project, candidate, 't1')
            _seed(project, candidate, 't2')

    def test_the_control_is_always_the_against_side_and_heads_the_report(self, project):
        self._three_arms(project)

        comparisons = _arms(project)

        assert [(c.arm.candidate, c.against.candidate, c.headline) for c in comparisons] == [
            (ALPHA, CTL, True), (BETA, CTL, True), (ALPHA, BETA, False),
        ]
        assert ArmTag.HEADLINE in comparisons[0].tags
        assert ArmTag.HEADLINE not in comparisons[2].tags

    @pytest.mark.parametrize('control', [None, 'absent-control'])
    def test_without_a_control_arm_every_pair_is_ordinary(self, project, control):
        self._three_arms(project)

        comparisons = _arms(project, control=control)

        assert [(c.arm.candidate, c.against.candidate) for c in comparisons] == [
            (ALPHA, BETA), (ALPHA, CTL), (BETA, CTL),
        ]
        assert not any(c.headline for c in comparisons)

    def test_a_candidate_keeps_only_its_own_comparisons(self, project):
        self._three_arms(project)

        comparisons = _arms(project, candidate=BETA)

        assert [(c.arm.candidate, c.against.candidate) for c in comparisons] == [
            (BETA, CTL), (ALPHA, BETA),
        ]


class TestTagsAndArms:
    def test_underpowered_below_n_min_shared_tasks(self, project):
        _seed(project, ALPHA, 't1')
        _seed(project, CTL, 't1')

        assert ArmTag.UNDERPOWERED in _pair(_arms(project, n_min=2), ALPHA, CTL).tags
        assert ArmTag.UNDERPOWERED not in _pair(_arms(project, n_min=1), ALPHA, CTL).tags

    def test_an_arm_is_a_candidate_on_one_cost_basis(self, project):
        _seed(project, ALPHA, 't1')
        _seed(project, ALPHA, 't2', cost_basis=CostBasis.SUBSCRIPTION)
        _seed(project, CTL, 't1')
        _seed(project, CTL, 't2')

        arms = {c.arm for c in _arms(project) if c.headline}

        assert arms == {ArmKey(ALPHA, CostBasis.METERED), ArmKey(ALPHA, CostBasis.SUBSCRIPTION)}


class TestArchitectShape:
    def test_architect_arms_compare_the_planned_outcome(self, project):
        seed_architect_cell(project, terminal_kind='planned', plan_steps=3, candidate=ALPHA, task_id='t1')
        seed_architect_cell(project, terminal_kind='declined', candidate=CTL, task_id='t1')
        seed_architect_cell(
            project, terminal_kind='planned', plan_steps=3, candidate=ALPHA, task_id='t2',
            reference_kind=ReferenceKind.NONE,
        )
        seed_architect_cell(
            project, terminal_kind='planned', plan_steps=2, candidate=CTL, task_id='t2',
            reference_kind=ReferenceKind.NONE,
        )

        comparison = _pair(_arms(project, shape=ShadowShape.ARCHITECT), ALPHA, CTL)

        assert (comparison.shared, comparison.outcome.mean) == (2, 0.5)
        assert comparison.to_dict()['outcome_name'] == 'planned'


class TestToDict:
    def test_the_json_form_names_both_arms_and_every_figure(self, project):
        _seed(project, ALPHA, 't1', metrics=BLOCKED_REVIEW_METRICS)
        _seed(project, CTL, 't1')

        payload = json.loads(json.dumps(_pair(_arms(project), ALPHA, CTL).to_dict()))

        assert payload['shape'] == 'implementer'
        assert payload['outcome_name'] == 'usable'
        assert payload['arm'] == {'candidate': ALPHA, 'cost_basis': 'metered'}
        assert payload['against'] == {'candidate': CTL, 'cost_basis': 'metered'}
        assert (payload['shared'], payload['headline']) == (1, True)
        assert payload['outcome']['mean_difference'] == -1.0
        assert set(payload['cost_difference']) == {
            'n', 'usd_difference', 'ci95_low', 'ci95_high', 'undefined_resamples', 'usd_imputed',
        }
        assert payload['cost_difference']['usd_difference'] is None
        assert payload['tags'] == ['HEADLINE']


class TestText:
    def test_the_headline_section_precedes_the_arm_pairs_and_both_carry_the_columns(self, project):
        for candidate in (ALPHA, BETA, CTL):
            _seed(project, candidate, 't1', cost_usd=2.0, metrics={'active_secs': 120.0})

        comparisons = _arms(project)
        lines = [*render_headline(comparisons), '', *render_arm_pairs(comparisons)]

        assert lines.index(HEADLINE_TITLE) < lines.index(ARM_PAIRS_TITLE)
        assert tuple(re.split(r'\s{2,}', lines[lines.index(HEADLINE_TITLE) + 1])) == ARM_COLUMNS
        assert tuple(re.split(r'\s{2,}', lines[lines.index(ARM_PAIRS_TITLE) + 1])) == ARM_COLUMNS
        headline = _section(lines, HEADLINE_TITLE)
        assert [(row['arm'], row['against']) for row in headline] == [(ALPHA, CTL), (BETA, CTL)]
        [ordinary] = _section(lines, ARM_PAIRS_TITLE)
        assert (ordinary['arm'], ordinary['against'], ordinary['shared']) == (ALPHA, BETA, '1')
        assert ordinary['$/outcome arm'] == '2.00'
        assert ordinary['active min Δ'].startswith('+0.0')

    def test_no_headline_renders_no_headline_section(self, project):
        _seed(project, ALPHA, 't1')
        _seed(project, BETA, 't1')

        assert render_headline(_arms(project, control=None)) == []


def _skip(
    project: SeededProject,
    candidate: str,
    task: str,
    reason: ShadowSkipReason,
    *,
    shape: ShadowShape = ShadowShape.IMPLEMENTER,
) -> None:
    """One skip as ShadowCoordinator._emit_skip writes it."""
    written = EventStore(project.db_path, 'run-shadow').emit(
        EventType.shadow_cell_skipped,
        task_id=task,
        data={'reason': reason.value, 'shape': shape.value, 'candidate': candidate},
    )
    assert written is not None


def _completeness(
    project: SeededProject,
    *,
    shape: ShadowShape = ShadowShape.IMPLEMENTER,
    candidate: str | None = None,
    window: CellWindow | None = None,
) -> BlockCompleteness:
    cells = read_shape_cells(project.store, PROJECT_ID, shape, None, window=window)
    skips = read_arm_skips(project.db_path, shape, window)
    return block_completeness(cells, skips, candidate=candidate)


def _gaps(completeness: BlockCompleteness, candidate: str) -> dict[BlockGap, int]:
    [arm] = [arm for arm in completeness.arms if arm.candidate == candidate]
    return {gap: count for gap, count in arm.gaps.items() if count}


class TestBlockCompleteness:
    def test_a_block_is_a_task_with_a_cell_or_an_arm_gate_skip(self, project):
        _seed(project, CTL, 't1')
        _skip(project, ALPHA, 't2', ShadowSkipReason.NO_CREDENTIALS)
        _skip(project, ALPHA, 't3', ShadowSkipReason.CREDITS_EXHAUSTED)
        _skip(project, ALPHA, 't4', ShadowSkipReason.SAMPLED_OUT)
        _skip(project, ALPHA, 't5', ShadowSkipReason.HOST_SATURATED)
        _skip(project, 'ghost', 't6', ShadowSkipReason.UNKNOWN_CANDIDATE)
        _skip(project, ALPHA, 't7', ShadowSkipReason.NO_CREDENTIALS, shape=ShadowShape.ARCHITECT)

        completeness = _completeness(project)

        assert completeness.blocks == 3
        assert [arm.candidate for arm in completeness.arms] == [ALPHA, CTL]

    def test_a_complete_block_has_a_scored_cell_for_every_slate_candidate(self, project):
        _seed(project, CTL, 't1')
        _seed(project, ALPHA, 't1', reference_kind=ReferenceKind.NONE)
        _seed(project, CTL, 't2')
        _seed(project, ALPHA, 't2', metrics=_FAILING)
        _seed(project, CTL, 't3')

        completeness = _completeness(project)

        assert (completeness.blocks, completeness.complete) == (3, 2)
        assert _gaps(completeness, ALPHA) == {BlockGap.NO_CELL: 1}
        assert _gaps(completeness, CTL) == {}

    @pytest.mark.parametrize(('cell', 'gap'), [
        ({'state': ShadowCellState.CAP_EXCLUDED}, BlockGap.CAP_EXCLUDED),
        ({'state': ShadowCellState.CAP_EXCLUDED, 'reason': CellEndReason.STUCK.value}, BlockGap.STUCK),
        ({'state': ShadowCellState.FAILED}, BlockGap.FAILED),
        ({'state': ShadowCellState.FAILED, 'reason': CellEndReason.LOST_TO_RESTARTS.value},
         BlockGap.LOST_TO_RESTARTS),
        ({'state': ShadowCellState.EXPIRED}, BlockGap.EXPIRED),
        ({'state': ShadowCellState.OPENED}, BlockGap.IN_FLIGHT),
        ({'state': ShadowCellState.RUNNING}, BlockGap.IN_FLIGHT),
        ({'state': ShadowCellState.AWAITING_REFERENCE}, BlockGap.IN_FLIGHT),
        ({'metrics': UNREVIEWED_METRICS}, BlockGap.UNREVIEWED),
        ({'missing': True}, BlockGap.RESULT_MISSING),
    ])
    def test_a_missed_block_with_a_cell_is_read_from_how_that_cell_ended(self, project, cell, gap):
        _seed(project, CTL, 't1')
        if 'state' in cell:
            seed_cell(project.store, candidate=ALPHA, task_id='t1', **cell)
        elif 'missing' in cell:
            gone = _seed(project, ALPHA, 't1')
            assert gone.result_path is not None
            gone.result_path.unlink()
        else:
            _seed(project, ALPHA, 't1', metrics=cell['metrics'])

        completeness = _completeness(project)

        assert (completeness.blocks, completeness.complete) == (1, 0)
        assert _gaps(completeness, ALPHA) == {gap: 1}

    @pytest.mark.parametrize(('reason', 'gap'), [
        (ShadowSkipReason.NO_CREDENTIALS, BlockGap.NO_CREDENTIALS),
        (ShadowSkipReason.CREDITS_EXHAUSTED, BlockGap.CREDITS_EXHAUSTED),
    ])
    def test_a_missed_block_with_only_an_arm_skip_is_read_from_the_skip(self, project, reason, gap):
        _seed(project, CTL, 't1')
        _skip(project, ALPHA, 't1', reason)

        assert _gaps(_completeness(project), ALPHA) == {gap: 1}

    def test_the_gaps_sum_to_the_missed_blocks(self, project):
        for task in ('t1', 't2', 't3', 't4'):
            _seed(project, CTL, task)
        _seed(project, ALPHA, 't1')
        seed_cell(project.store, candidate=ALPHA, task_id='t2', state=ShadowCellState.FAILED)
        _skip(project, ALPHA, 't3', ShadowSkipReason.NO_CREDENTIALS)
        _skip(project, BETA, 't5', ShadowSkipReason.CREDITS_EXHAUSTED)

        completeness = _completeness(project)

        assert completeness.blocks == 5
        for arm in completeness.arms:
            assert sum(arm.gaps.values()) == arm.missing
        assert {arm.candidate: arm.missing for arm in completeness.arms} == {ALPHA: 4, BETA: 5, CTL: 1}
        assert _gaps(completeness, ALPHA) == {
            BlockGap.FAILED: 1, BlockGap.NO_CREDENTIALS: 1, BlockGap.NO_CELL: 2,
        }
        assert _gaps(completeness, BETA) == {BlockGap.CREDITS_EXHAUSTED: 1, BlockGap.NO_CELL: 4}

    def test_a_cell_decides_the_gap_over_a_skip_for_the_same_task(self, project):
        _seed(project, CTL, 't1')
        _seed(project, CTL, 't2')
        _skip(project, ALPHA, 't1', ShadowSkipReason.NO_CREDENTIALS)
        seed_cell(project.store, candidate=ALPHA, task_id='t1', state=ShadowCellState.EXPIRED)
        _skip(project, ALPHA, 't2', ShadowSkipReason.NO_CREDENTIALS)
        _seed(project, ALPHA, 't2')

        completeness = _completeness(project)

        assert completeness.complete == 1
        assert _gaps(completeness, ALPHA) == {BlockGap.EXPIRED: 1}

    def test_with_several_skips_and_no_cell_the_latest_skip_decides(self, project):
        _seed(project, CTL, 't1')
        _skip(project, ALPHA, 't1', ShadowSkipReason.NO_CREDENTIALS)
        _skip(project, ALPHA, 't1', ShadowSkipReason.CREDITS_EXHAUSTED)

        assert _gaps(_completeness(project), ALPHA) == {BlockGap.CREDITS_EXHAUSTED: 1}

    def test_a_restart_refused_rerun_is_lost_to_restarts_with_no_skip(self, project):
        _seed(project, CTL, 't1')
        seed_cell(
            project.store, candidate=ALPHA, task_id='t1', state=ShadowCellState.FAILED,
            reason=CellEndReason.LOST_TO_RESTARTS.value, attempts=2,
        )

        assert _gaps(_completeness(project), ALPHA) == {BlockGap.LOST_TO_RESTARTS: 1}

    def test_a_consequence_leg_one_that_warranted_no_leg_two_is_no_cell(self, project):
        for candidate in (ALPHA, CTL):
            seed_consequence_chain(project, terminal_kind='planned', candidate=candidate, task_id='t1')
        seed_consequence_chain(project, terminal_kind='planned', candidate=ALPHA, task_id='t2')
        seed_consequence_chain(
            project, terminal_kind='declined', candidate=CTL, task_id='t2', with_leg_two=False,
        )

        completeness = _completeness(project, shape=ShadowShape.ARCHITECT_CONSEQUENCE)

        assert (completeness.blocks, completeness.complete) == (2, 1)
        assert _gaps(completeness, CTL) == {BlockGap.NO_CELL: 1}

    def test_the_candidate_filters_the_rows_but_not_the_block_totals(self, project):
        _seed(project, CTL, 't1')
        _seed(project, ALPHA, 't1')
        _seed(project, CTL, 't2')

        completeness = _completeness(project, candidate=ALPHA)

        assert (completeness.blocks, completeness.complete) == (2, 1)
        assert [arm.candidate for arm in completeness.arms] == [ALPHA]

    def test_a_dated_window_keeps_a_skip_by_its_event_timestamp(self, project):
        _skip(project, ALPHA, 't1', ShadowSkipReason.NO_CREDENTIALS)
        past = datetime(2020, 1, 1, tzinfo=UTC)

        kept = read_arm_skips(project.db_path, ShadowShape.IMPLEMENTER, CellWindow(running_from=past))
        dropped = read_arm_skips(
            project.db_path, ShadowShape.IMPLEMENTER, CellWindow(running_before=past),
        )

        assert [(skip.task_id, skip.candidate, skip.reason) for skip in kept] == [
            ('t1', ALPHA, ShadowSkipReason.NO_CREDENTIALS),
        ]
        assert dropped == ()

    def test_a_served_model_window_drops_every_skip(self, project):
        _skip(project, ALPHA, 't1', ShadowSkipReason.NO_CREDENTIALS)

        window = CellWindow(served_model='glm-5.3')

        assert read_arm_skips(project.db_path, ShadowShape.IMPLEMENTER, window) == ()
        assert len(read_arm_skips(project.db_path, ShadowShape.IMPLEMENTER, None)) == 1

    def test_an_unreadable_events_table_raises_rather_than_reading_as_no_skips(self, project):
        _skip(project, ALPHA, 't1', ShadowSkipReason.NO_CREDENTIALS)
        # A bare DROP would be undone by EventStore's CREATE TABLE IF NOT EXISTS, so
        # the table is replaced by one the read cannot select from.
        with sqlite3.connect(project.db_path) as conn:
            conn.execute('DROP TABLE events')
            conn.execute('CREATE TABLE events (id INTEGER PRIMARY KEY)')

        with pytest.raises(sqlite3.OperationalError):
            read_arm_skips(project.db_path, ShadowShape.IMPLEMENTER, None)

    def test_a_skip_payload_missing_a_field_raises_naming_the_event(self, project):
        event_id = EventStore(project.db_path, 'run-shadow').emit(
            EventType.shadow_cell_skipped,
            task_id='t1',
            data={'reason': ShadowSkipReason.NO_CREDENTIALS.value, 'shape': 'implementer'},
        )

        with pytest.raises(ValueError, match=rf'\b{event_id}\b'):
            read_arm_skips(project.db_path, ShadowShape.IMPLEMENTER, None)

    @pytest.mark.parametrize('data', [
        {'reason': 'concurrency_full', 'shape': 'implementer', 'candidate': ALPHA},
        {'reason': ShadowSkipReason.NO_CREDENTIALS.value, 'shape': 'retired-shape', 'candidate': ALPHA},
    ])
    def test_a_skip_of_a_retired_reason_or_shape_is_not_parsed(self, project, data):
        # Task 11756 retired concurrency_full: a skip outside this shape's
        # arm gates never reaches the strict parse, so a retired vocabulary
        # entry cannot crash the report.
        EventStore(project.db_path, 'run-shadow').emit(
            EventType.shadow_cell_skipped, task_id='t1', data=data,
        )
        _skip(project, ALPHA, 't2', ShadowSkipReason.NO_CREDENTIALS)

        skips = read_arm_skips(project.db_path, ShadowShape.IMPLEMENTER, None)

        assert [skip.task_id for skip in skips] == ['t2']

    def test_the_text_form_is_one_row_per_shape_and_candidate_under_its_title(self, project):
        _seed(project, CTL, 't1')
        _seed(project, ALPHA, 't1')
        _seed(project, CTL, 't2')
        _skip(project, ALPHA, 't3', ShadowSkipReason.NO_CREDENTIALS)

        lines = render_completeness([_completeness(project)])

        assert lines[0] == COMPLETENESS_TITLE
        assert tuple(re.split(r'\s{2,}', lines[1].strip())) == COMPLETENESS_COLUMNS
        rows = {row['candidate']: row for row in _section(lines, COMPLETENESS_TITLE)}
        assert set(rows) == {ALPHA, CTL}
        alpha = rows[ALPHA]
        assert (alpha['shape'], alpha['blocks'], alpha['complete'], alpha['missing']) == (
            'implementer', '3', '1', '2',
        )
        assert (alpha['no_cell'], alpha['no_credentials'], alpha['failed']) == ('1', '1', '0')

    def test_the_json_form(self, project):
        _seed(project, CTL, 't1')
        _skip(project, ALPHA, 't1', ShadowSkipReason.CREDITS_EXHAUSTED)

        payload = json.loads(json.dumps(_completeness(project).to_dict()))

        assert set(payload) == {'shape', 'blocks', 'complete', 'arms'}
        assert (payload['shape'], payload['blocks'], payload['complete']) == ('implementer', 1, 0)
        alpha = payload['arms'][0]
        assert (alpha['candidate'], alpha['missing']) == (ALPHA, 1)
        assert list(alpha['gaps']) == [gap.value for gap in BlockGap]
        assert alpha['gaps']['credits_exhausted'] == 1
