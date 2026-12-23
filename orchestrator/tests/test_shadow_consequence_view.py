"""The architect-consequence view of two candidate architects (evals/shadow_consequence_view.py).

Contract: plans/live-shadow-eval-prd.md C5 and θ2's Fable-as-architect view:
leg-2 deltas over the tasks both arms scored, each arm's ALL-IN cost per
usable outcome (every leg-1 attempt charged, declines included), abandoned
spend beside it, and the leg-1 decline split, so a candidate that declines
hard tasks cannot look better on survivors alone (INV-11).
"""

from __future__ import annotations

import json
import re
import statistics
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

from orchestrator.evals.shadow_cell_readings import CellWindow
from orchestrator.evals.shadow_consequence_view import (
    ConsequenceView,
    read_consequence_view,
    render_consequence_view,
)
from orchestrator.evals.shadow_figures import underpowered_wording
from orchestrator.run_store import ShadowCell
from orchestrator.shadow_run_contract import CellEndReason
from orchestrator.shadow_types import (
    CostBasis,
    PlanSource,
    ReferenceKind,
    ShadowCellState,
    ShadowShape,
)

ARM = 'architect-fable52-max'
AGAINST = 'architect-opus-max'
_FAILING = {'tests_pass': False}
_LOST = CellEndReason.LOST_TO_RESTARTS.value
_UNMEASURED = {'abandoned_cost_usd': None, 'abandoned_cost_credits': None}
DELTAS_TITLE = 'leg-2 deltas, arm minus against, over the tasks both arms scored'
DELTA_COLUMNS = ('outcome', 'Δ [95% CI]', 'var', 'n')
DELTA_NAMES = (
    'usable', 'tests_pass', 'review_blocking_issues', 'iterations', 'leg2_cost_usd',
    'chain_cost_usd',
)
ARMS_TITLE = (
    'per arm: all-in cost per usable (every leg-1 attempt, declines included, plus leg 2), '
    'abandoned spend beside it, the leg-1 decline split and the counts'
)
ARM_FIGURES = (
    '$/usable all-in', 'credits/usable all-in', 'abandoned $', 'leg-1 terminal_kind',
    'leg-1 cap_excluded', 'leg-1 stuck', 'leg-1 expired', 'leg-1 failed', 'leg-1 lost to restarts',
    'leg-1 re-run', 'leg-2 cap_excluded', 'leg-2 stuck', 'leg-2 expired', 'leg-2 failed',
    'leg-2 lost to restarts', 'leg-2 re-run', 'leg-2 unreferenced', 'leg-2 unreviewed',
    'leg-2 in_flight',
)


@pytest.fixture
def project(tmp_path) -> SeededProject:
    return make_project(tmp_path)


def _view(
    project: SeededProject, *, n_min: int = 1, window: CellWindow | None = None,
) -> ConsequenceView:
    return read_consequence_view(
        project.db_path, project_id=PROJECT_ID, arm=ARM, against=AGAINST, n_min=n_min,
        window=window,
    )


def _chain(
    project: SeededProject, candidate: str, task: str, *, planned: bool = True, **overrides: Any,
):
    return seed_consequence_chain(
        project,
        terminal_kind='planned' if planned else 'declined',
        with_leg_two=planned,
        candidate=candidate,
        task_id=task,
        **overrides,
    )


def _leg_one(project: SeededProject, candidate: str, task: str, **overrides: Any) -> ShadowCell:
    return seed_architect_cell(
        project, terminal_kind='planned', plan_steps=2, candidate=candidate, task_id=task,
        **overrides,
    )


def _leg_two_ended(
    project: SeededProject, candidate: str, task: str, **overrides: Any,
) -> ShadowCell:
    """A planned leg 1 and a leg 2 that never settled, in the state *overrides* names."""
    parent = _leg_one(project, candidate, task)
    return seed_cell(
        project.store, shape=ShadowShape.ARCHITECT_CONSEQUENCE, candidate=candidate,
        task_id=task, parent_cell_id=parent.cell_id, plan_source=PlanSource.CANDIDATE,
        **overrides,
    )


def _leg_two_scored(
    project: SeededProject,
    candidate: str,
    task: str,
    *,
    metrics: dict[str, Any] | None = None,
    **overrides: Any,
) -> ShadowCell:
    parent = _leg_one(project, candidate, task)
    return seed_scored_cell(
        project, metrics=metrics, shape=ShadowShape.ARCHITECT_CONSEQUENCE, candidate=candidate,
        task_id=task, parent_cell_id=parent.cell_id, plan_source=PlanSource.CANDIDATE,
        **overrides,
    )


def _population(project: SeededProject) -> None:
    """Every case the view must keep in view, over both arms."""
    _chain(project, ARM, 't1')
    _chain(project, AGAINST, 't1')
    _chain(project, ARM, 't2')
    _chain(project, AGAINST, 't2', leg_two_metrics=_FAILING)
    _chain(project, ARM, 't3')                          # only ARM planned
    _chain(project, AGAINST, 't3', planned=False)       # a decline
    _chain(project, ARM, 't4', planned=False)
    _chain(project, AGAINST, 't4')
    seed_cell(project.store, shape=ShadowShape.ARCHITECT, candidate=ARM, task_id='t5',
              state=ShadowCellState.CAP_EXCLUDED)        # a leg-1 cap_excluded
    seed_cell(project.store, shape=ShadowShape.ARCHITECT, candidate=AGAINST, task_id='t6',
              state=ShadowCellState.FAILED, reason=_LOST, attempts=2, **_UNMEASURED)
    _chain(project, ARM, 't7', leg_two_reference=ReferenceKind.NONE)
    _chain(project, AGAINST, 't7')
    _leg_two_ended(project, ARM, 't8', state=ShadowCellState.EXPIRED)
    _chain(project, AGAINST, 't8')
    _leg_two_scored(project, ARM, 't9', attempts=2, **_UNMEASURED)
    _chain(project, AGAINST, 't9')
    _leg_two_scored(project, ARM, 't10', metrics=dict(UNREVIEWED_METRICS))
    _chain(project, AGAINST, 't10')


def _figure_rows(text: str, title: str) -> tuple[tuple[str, ...], dict[str, dict[str, str]]]:
    """A titled table's header and its rows, keyed by each row's first cell."""
    lines = text.splitlines()
    start = lines.index(title)
    header = tuple(re.split(r'\s{2,}', lines[start + 1].strip()))
    rows: dict[str, dict[str, str]] = {}
    for line in lines[start + 3:]:
        if not line.strip():
            break
        cells = re.split(r'\s{2,}', line.strip())
        rows[cells[0]] = dict(zip(header, cells, strict=True))
    return header, rows


class TestPairs:
    def test_a_pair_is_a_task_both_arms_scored_a_leg_two_on(self, project):
        _population(project)

        # t1, t2, t7 (an unreferenced leg 2 still scores) and t9 (a re-run that settled).
        assert _view(project).pairs == 4


class TestDeltas:
    def test_the_leg_two_deltas_are_arm_minus_against_in_order(self, project):
        _chain(project, ARM, 't1', cost_usd=1.0, leg_two_metrics={'iterations': 2})
        _chain(project, AGAINST, 't1', cost_usd=2.0, leg_two_metrics={'iterations': 4})
        _chain(project, ARM, 't2', cost_usd=1.0)
        _chain(project, AGAINST, 't2', cost_usd=2.0, leg_two_metrics=_FAILING)
        _chain(project, ARM, 't3', cost_usd=1.0)
        _chain(project, AGAINST, 't3', cost_usd=2.0, leg_two_metrics=dict(BLOCKED_REVIEW_METRICS))

        view = _view(project)

        assert [delta.name for delta in view.deltas] == list(DELTA_NAMES)
        found = {delta.name: delta.difference for delta in view.deltas}
        assert found['usable'].n == 3
        assert found['usable'].mean == pytest.approx(2 / 3)
        assert found['tests_pass'].mean == pytest.approx(1 / 3)
        assert found['tests_pass'].variance == pytest.approx(statistics.variance([0.0, 1.0, 0.0]))
        assert found['review_blocking_issues'].mean == pytest.approx(-2 / 3)
        assert found['iterations'].mean == pytest.approx(-2 / 3)
        assert found['leg2_cost_usd'].mean == pytest.approx(-1.0)
        assert found['chain_cost_usd'].mean == pytest.approx(-2.0)
        assert all(found[name].ci_low is not None for name in DELTA_NAMES)


class TestAllInCost:
    def test_every_leg_one_attempt_is_charged_to_the_usable_leg_twos(self, project):
        _chain(project, ARM, 't1', cost_usd=1.0)
        _chain(project, ARM, 't2', planned=False, cost_usd=3.0)
        seed_cell(project.store, shape=ShadowShape.ARCHITECT, candidate=ARM, task_id='t3',
                  state=ShadowCellState.CAP_EXCLUDED, cost_usd=2.0)
        _chain(project, AGAINST, 't1', cost_usd=0.5)

        view = _view(project)

        assert view.arm.cost.usd_per_outcome == 7.0
        assert view.against.cost.usd_per_outcome == 1.0
        assert view.cost_difference.n == 1
        assert view.cost_difference.difference == 1.0

    def test_an_imputed_arm_carries_credits_and_the_imputed_tag(self, project):
        subscription = {'cost_basis': CostBasis.SUBSCRIPTION, 'cost_usd': 1.0, 'cost_credits': 3.0}
        _chain(project, ARM, 't1', **subscription)
        _chain(project, AGAINST, 't1')

        view = _view(project)

        assert view.arm.cost.usd_imputed is True
        assert view.arm.cost.credits_per_outcome == 6.0
        assert view.against.cost.credits_per_outcome is None
        _, rows = _figure_rows(render_consequence_view(view), ARMS_TITLE)
        assert rows['$/usable all-in'][ARM].endswith('[imputed]')
        assert not rows['$/usable all-in'][AGAINST].endswith('[imputed]')


class TestAbandonedSpend:
    def test_abandoned_spend_sits_beside_the_all_in_cost_and_is_not_folded_into_it(self, project):
        leg_one = _leg_one(project, ARM, 't1', cost_usd=1.0, attempts=2, abandoned_cost_usd=0.25)
        _chain(project, AGAINST, 't1')
        seed_scored_cell(
            project, shape=ShadowShape.ARCHITECT_CONSEQUENCE, candidate=ARM, task_id='t1',
            parent_cell_id=leg_one.cell_id, plan_source=PlanSource.CANDIDATE, cost_usd=1.0,
        )

        view = _view(project)

        assert view.arm.abandoned_cost_usd == 0.25
        assert view.arm.cost.usd_per_outcome == 2.0
        _, rows = _figure_rows(render_consequence_view(view), ARMS_TITLE)
        assert rows['abandoned $'][ARM] == '0.25'
        assert rows['abandoned $'][AGAINST] == '-'

    def test_an_unmeasured_abandoned_attempt_reads_unmeasured(self, project):
        _population(project)

        _, rows = _figure_rows(render_consequence_view(_view(project)), ARMS_TITLE)

        assert rows['abandoned $'][ARM] == 'unmeasured'
        assert rows['abandoned $'][AGAINST] == 'unmeasured'


class TestDeclineSplitAndCounts:
    def test_the_leg_one_split_and_ended_counts(self, project):
        _population(project)
        seed_cell(project.store, shape=ShadowShape.ARCHITECT, candidate=ARM, task_id='t11',
                  state=ShadowCellState.CAP_EXCLUDED, reason=CellEndReason.STUCK.value)

        view = _view(project)

        assert dict(view.arm.leg_one.terminal_kinds) == {'declined': 1, 'planned': 7}
        assert (view.arm.leg_one.cap_excluded, view.arm.leg_one.stuck) == (1, 1)
        assert dict(view.against.leg_one.terminal_kinds) == {'declined': 1, 'planned': 7}
        assert (view.against.leg_one.lost_to_restarts, view.against.leg_one.failed) == (1, 0)
        assert view.against.leg_one.rerun == 1

    def test_the_leg_two_counts(self, project):
        _population(project)
        _leg_two_ended(project, ARM, 't11', state=ShadowCellState.FAILED, reason=_LOST,
                       attempts=2, **_UNMEASURED)
        _leg_two_ended(project, ARM, 't12', state=ShadowCellState.FAILED)
        _leg_two_ended(project, ARM, 't13', state=ShadowCellState.CAP_EXCLUDED)
        _leg_two_ended(project, ARM, 't14', state=ShadowCellState.CAP_EXCLUDED,
                       reason=CellEndReason.STUCK.value)
        _leg_two_ended(project, ARM, 't15', state=ShadowCellState.RUNNING)

        leg_two = _view(project).arm.leg_two

        assert (
            leg_two.cap_excluded, leg_two.stuck, leg_two.expired, leg_two.failed,
            leg_two.lost_to_restarts, leg_two.rerun, leg_two.unreferenced, leg_two.unreviewed,
            leg_two.in_flight,
        ) == (1, 1, 1, 1, 1, 2, 1, 1, 1)


class TestTagAndText:
    def test_underpowered_below_n_min_pairs(self, project):
        _chain(project, ARM, 't1')
        _chain(project, AGAINST, 't1')

        assert 'UNDERPOWERED' in [tag.value for tag in _view(project, n_min=2).tags]
        assert _view(project, n_min=1).tags == ()

    def test_the_text_names_both_arms_and_carries_every_table(self, project):
        _population(project)

        text = render_consequence_view(_view(project, n_min=5))

        head = text.splitlines()[:3]
        assert ARM in head[0] and AGAINST in head[0]
        assert 'pairs 4' in head[1] and 'n_min 5' in head[1] and 'UNDERPOWERED' in head[1]
        assert head[2] == underpowered_wording(5)
        header, deltas = _figure_rows(text, DELTAS_TITLE)
        assert header == DELTA_COLUMNS
        assert list(deltas) == [*DELTA_NAMES, 'chain $/usable']
        assert deltas['usable']['n'] == '4'
        header, arms = _figure_rows(text, ARMS_TITLE)
        assert header == ('figure', ARM, AGAINST)
        assert tuple(arms) == ARM_FIGURES
        assert arms['leg-1 terminal_kind'][ARM] == 'declined:1,planned:7'
        assert arms['leg-2 expired'][ARM] == '1'


class TestJson:
    def test_the_json_form_carries_every_figure(self, project):
        _population(project)

        payload = json.loads(json.dumps(_view(project).to_dict()))

        assert payload['kind'] == 'consequence_view'
        assert (payload['pairs'], payload['complete'], payload['result_missing']) == (4, True, [])
        assert [delta['name'] for delta in payload['deltas']] == list(DELTA_NAMES)
        assert payload['arm']['candidate'] == ARM
        assert payload['against']['candidate'] == AGAINST
        assert payload['arm']['cost_per_usable']['cost_basis'] == 'metered'
        assert payload['arm']['leg_one']['terminal_kinds'] == {'declined': 1, 'planned': 7}
        assert payload['arm']['leg_two']['expired'] == 1
        assert payload['arm']['abandoned_cost_usd'] is None
        assert set(payload['cost_difference']) == {
            'n', 'usd_difference', 'ci95_low', 'ci95_high', 'undefined_resamples', 'usd_imputed',
        }

    @pytest.mark.parametrize('leg', ['leg_one', 'leg_two'])
    def test_an_unreadable_result_of_either_leg_makes_it_incomplete(self, project, leg):
        chain = _chain(project, ARM, 't1')
        _chain(project, AGAINST, 't1')
        gone = chain.leg_one if leg == 'leg_one' else chain.leg_two
        assert gone is not None and gone.result_path is not None
        gone.result_path.unlink()

        payload = _view(project).to_dict()

        assert payload['complete'] is False
        assert [missing['cell_id'] for missing in payload['result_missing']] == [gone.cell_id]


class TestRefusals:
    def test_an_arm_with_no_cells_still_renders_with_zero_pairs(self, project):
        _chain(project, AGAINST, 't1')

        view = _view(project)

        assert view.pairs == 0
        assert 'UNDERPOWERED' in [tag.value for tag in view.tags]
        assert ARM in render_consequence_view(view)

    def test_an_arm_against_itself_is_refused_naming_both(self, project):
        with pytest.raises(ValueError, match=rf'{ARM}.*{ARM}'):
            read_consequence_view(
                project.db_path, project_id=PROJECT_ID, arm=ARM, against=ARM, n_min=1,
            )

    def test_a_served_model_window_reads_only_that_model_s_cells(self, project):
        _chain(project, ARM, 't1')
        _chain(project, AGAINST, 't1')

        assert _view(project, window=CellWindow(served_model='glm-5.3')).pairs == 0
