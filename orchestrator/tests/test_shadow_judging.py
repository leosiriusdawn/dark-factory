"""The side-by-side judging's population and run (evals/shadow_judging.py), over a real RunStore.

Cells are seeded through ``_shadow_judge_seed``, so each judged arm has its
result written and its diff and fixture kept beside it as a workflow cell
keeps them. The rules are pre-registered in plans/live-shadow-eval-prd.md
§"Blind side-by-side judging (task 11771)".
"""

from __future__ import annotations

from datetime import timedelta

import pytest
from _shadow_judge_seed import (
    CANDIDATE,
    CONTROL,
    OTHER_CANDIDATE,
    seed_judged_arm,
    seed_judged_task,
)
from _shadow_report_seed import PROJECT_ID, SETTLED_AT, make_project

from orchestrator.evals.shadow_judging import JudgingSkip, judging_population
from orchestrator.shadow_types import ShadowCellState

pytestmark = pytest.mark.medium


def _population(project, **kwargs):
    return judging_population(project.store, PROJECT_ID, CONTROL, **kwargs)


def test_population_pairs_each_candidate_cell_with_the_control_cell_of_its_task(tmp_path):
    project = make_project(tmp_path)
    seeded = {task_id: seed_judged_task(project, task_id) for task_id in ('101', '102', '103')}

    population = _population(project)

    assert len(population.pairs) == 6
    assert population.skipped == ()
    for pair in population.pairs:
        control, arms = seeded[pair.candidate_cell.task_id]
        assert pair.control_cell == control
        assert pair.candidate_cell == arms[pair.candidate_cell.candidate]
        assert pair.candidate_cell.candidate != CONTROL
    assert {(pair.candidate_cell.task_id, pair.candidate_cell.candidate) for pair in population.pairs} == {
        (task_id, candidate) for task_id in seeded for candidate in (CANDIDATE, OTHER_CANDIDATE)
    }


def test_only_finished_runs_enter(tmp_path):
    project = make_project(tmp_path)
    finished = {
        ShadowCellState.AWAITING_REFERENCE: '201', ShadowCellState.SETTLED: '202', ShadowCellState.EXPIRED: '203',
    }
    unfinished = {ShadowCellState.CAP_EXCLUDED: '204', ShadowCellState.FAILED: '205', ShadowCellState.RUNNING: '206'}
    for state, task_id in {**finished, **unfinished}.items():
        seed_judged_arm(project, candidate=CONTROL, task_id=task_id, diff_text='+control\n')
        overrides = {'tip_sha': None, 'run_ended_at': None} if state is ShadowCellState.RUNNING else {}
        seed_judged_arm(project, candidate=CANDIDATE, task_id=task_id, diff_text='+cand\n', state=state, **overrides)

    population = _population(project)

    assert sorted(pair.candidate_cell.task_id for pair in population.pairs) == sorted(finished.values())
    assert {pair.candidate_cell.state for pair in population.pairs} == set(finished)
    assert population.skipped == ()


def test_unjudgeable_cells_are_counted_under_their_reason(tmp_path):
    project = make_project(tmp_path)
    no_control = seed_judged_arm(project, candidate=CANDIDATE, task_id='301', diff_text='+c\n')
    seed_judged_arm(project, candidate=CONTROL, task_id='302', diff_text='+ctl\n')
    no_tip = seed_judged_arm(project, candidate=CANDIDATE, task_id='302', diff_text='+c\n', tip_sha=None)
    no_fixture = seed_judged_arm(project, candidate=OTHER_CANDIDATE, task_id='302', diff_text='+o\n', keep_fixture=False)
    seed_judged_arm(project, candidate=CONTROL, task_id='303', diff_text='+ctl\n', keep_diff=False)
    behind_control = [
        seed_judged_arm(project, candidate=candidate, task_id='303', diff_text='+x\n')
        for candidate in (CANDIDATE, OTHER_CANDIDATE)
    ]

    population = _population(project)

    assert population.pairs == ()
    skipped = {(arm.cell_id, arm.task_id, arm.candidate, arm.reason) for arm in population.skipped}
    assert skipped == {
        (no_control.cell_id, '301', CANDIDATE, JudgingSkip.NO_CONTROL),
        (no_tip.cell_id, '302', CANDIDATE, JudgingSkip.NO_TIP),
        (no_fixture.cell_id, '302', OTHER_CANDIDATE, JudgingSkip.INPUTS_MISSING),
        *((cell.cell_id, '303', cell.candidate, JudgingSkip.INPUTS_MISSING) for cell in behind_control),
    }


def test_limit_tasks_takes_the_first_tasks_by_the_controls_run_end(tmp_path):
    project = make_project(tmp_path)
    ended = {'401': 3, '402': 1, '403': 2}
    for task_id, hours in ended.items():
        seed_judged_task(project, task_id, candidates=(CANDIDATE,), run_ended_at=SETTLED_AT - timedelta(hours=hours))

    population = _population(project, limit_tasks=2)

    assert sorted(pair.candidate_cell.task_id for pair in population.pairs) == ['401', '403']
    with pytest.raises(ValueError, match='limit_tasks'):
        _population(project, limit_tasks=0)


def test_population_refuses_a_pair_whose_cells_disagree_on_base(tmp_path):
    project = make_project(tmp_path)
    control = seed_judged_arm(project, candidate=CONTROL, task_id='501', diff_text='+ctl\n', base_sha='a' * 40)
    candidate = seed_judged_arm(project, candidate=CANDIDATE, task_id='501', diff_text='+c\n', base_sha='c' * 40)

    with pytest.raises(ValueError) as raised:
        _population(project)

    for named in (control.cell_id, candidate.cell_id, 'a' * 40, 'c' * 40):
        assert named in str(raised.value)
